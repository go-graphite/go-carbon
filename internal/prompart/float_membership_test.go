package prompart

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
)

func TestOwnerMembershipBoundsAcrossSeals(t *testing.T) {
	const (
		tenant = "tenant"
		metric = "metric"
		count  = ownerMembershipBatchSize*4 + 1
	)
	ctx := t.Context()
	root := t.TempDir()
	reader := NewFloatReader(ReaderOptions{BlocksCacheBytes: 4 << 20})
	t.Cleanup(func() {
		if err := reader.Close(); err != nil {
			t.Error(err)
		}
	})

	for part, stamp := range []int64{1000, 3000} {
		rows := make([]prom.WriteSeries, 0, count)
		for i := range count {
			name := prom.AppendValidatedName(nil, tenant, metric, []prom.Label{{Name: "id", Value: fmt.Sprint(i)}})
			rows = append(rows, prom.WriteSeries{
				Name: string(name),
				Data: []points.Point{{Timestamp: stamp, Value: float64(i)}},
			})
		}
		head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{tenant: rows})
		if err != nil {
			t.Fatal(err)
		}
		seq := uint64(part + 1)
		path := filepath.Join(root, fmt.Sprint(seq))
		seal, err := PublishFloatSeal(ctx, path, v2part.PartID{1}, seq, seq, head, true)
		if err != nil {
			t.Fatal(err)
		}
		if err := seal.Close(); err != nil {
			t.Fatal(err)
		}
		reopened, err := OpenFloatSeal(ctx, path, v2part.PartID{1}, seq, seq, true)
		if err != nil {
			t.Fatal(err)
		}
		part := &reopened.blocks[0].parts[0]
		// Bounds are sufficient. Make any attempt to decode a frame fail.
		for j := range part.frames {
			part.frames[j] = -1
		}
		reader.InstallFloatSeal(reopened, 0)
	}

	req := prom.SelectRequest{Tenant: tenant, Start: 2000, End: 2000, LabelsOnly: true,
		Matchers: []prom.Matcher{{Name: "__name__", Type: "=", Value: metric}}}
	rows, err := reader.Select(ctx, req)
	if err != nil || len(rows) != count {
		t.Fatalf("gap membership: got %d rows, want %d, err=%v", len(rows), count, err)
	}
}

func TestOwnerMembershipBoundsMatchLegacy(t *testing.T) {
	const tenant = "tenant"
	ctx := t.Context()
	id := v2part.PartID{1}
	root, indexes := t.TempDir(), t.TempDir()
	newReader := func() *Reader {
		r := NewFloatReader(ReaderOptions{PostingsCacheBytes: 4 << 20})
		t.Cleanup(func() {
			if err := r.Close(); err != nil {
				t.Error(err)
			}
		})
		return r
	}
	live, sealed, restarted, legacy := newReader(), newReader(), newReader(), newReader()
	series := func(metric string, stamps, late []int64) prom.WriteSeries {
		name := prom.AppendValidatedName(nil, tenant, metric, nil)
		data := make([]points.Point, len(stamps))
		for i, stamp := range stamps {
			data[i] = points.Point{Timestamp: stamp, Value: float64(i)}
		}
		return prom.WriteSeries{Name: string(name), Data: data, Late: prom.NewLateSamples(late)}
	}
	dense := make([]int64, 34)
	for i := range dense {
		dense[i] = int64(i) * 113
	}
	first := []prom.WriteSeries{
		series("split", []int64{1000}, nil),
		series("isolated", append(slices.Clone(dense), 50000, 50100), nil),
		series("complex", dense[:20], nil),
		series("late", []int64{1000, ownerChunkRange - 20}, []int64{ownerChunkRange - 20}),
		series("aligned", []int64{ownerChunkRange - 20, ownerChunkRange + 20}, nil),
	}
	second := []prom.WriteSeries{
		series("split", []int64{3000}, nil),
		series("complex", append(slices.Clone(dense[20:]), 50000, 50100), nil),
		series("late", []int64{ownerChunkRange + 20}, []int64{ownerChunkRange + 20}),
	}
	for i, group := range [][]prom.WriteSeries{first, second} {
		head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{tenant: group})
		if err != nil {
			t.Fatal(err)
		}
		live.AppendFloatHead(head)
		seq := uint64(i + 1)
		dir := filepath.Join(root, fmt.Sprint(seq))
		part, err := PublishFloatSeal(ctx, dir, id, seq, seq, head, true)
		if err != nil {
			t.Fatal(err)
		}
		sealed.InstallFloatSeal(part, 0)
		if err := WriteFloatSealIndexes(ctx, indexes, part, false); err != nil {
			t.Fatal(err)
		}
		checkpoint, err := OpenCheckpointFloatSeal(ctx, dir, indexes, id, seq, seq, true)
		if err != nil {
			t.Fatal(err)
		}
		restarted.InstallFloatSeal(checkpoint, 0)

		// Leave the canonical data and the late arrival lists as a legacy
		// seal would have written them.
		path := filepath.Join(dir, floatManifest)
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var manifest floatSealManifest
		if err := json.Unmarshal(raw, &manifest); err != nil {
			t.Fatal(err)
		}
		manifest.Late = map[string]map[int][]int64{tenant: legacyLateRows(head.blocks[0].part.late)}
		for name, ref := range manifest.LateObjects {
			if err := os.Remove(filepath.Join(dir, name, ref.Name)); err != nil {
				t.Fatal(err)
			}
		}
		manifest.LateObjects = nil
		for name := range manifest.Membership {
			if err := os.Remove(filepath.Join(dir, name, ownerMembershipFile)); err != nil {
				t.Fatal(err)
			}
		}
		manifest.Membership = nil
		raw, err = json.Marshal(manifest)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		old, err := OpenFloatSeal(ctx, dir, id, seq, seq, true)
		if err != nil {
			t.Fatal(err)
		}
		legacy.InstallFloatSeal(old, 0)
	}

	for _, window := range []sourceWindow{
		{0, 0}, {1200, 1300}, {2000, 2001}, {49800, 49900}, {50000, 50100},
		{ownerChunkRange - 1, ownerChunkRange - 1},
		{ownerChunkRange - 1, ownerChunkRange + 1},
		{0, ownerChunkRange + 1},
	} {
		for _, labelsOnly := range []bool{false, true} {
			req := prom.SelectRequest{Tenant: tenant, Start: window.start, End: window.end,
				LabelsOnly: labelsOnly, KeepSourceSeries: true,
				Matchers: []prom.Matcher{{Name: "__name__", Type: "=~", Value: ".+"}}}
			want, err := legacy.Select(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			for i, reader := range []*Reader{live, sealed, restarted} {
				got, err := reader.Select(ctx, req)
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("stage %d, window %+v, labelsOnly %v: got %+v, want %+v, err %v",
						i, window, labelsOnly, got, want, err)
				}
			}
		}
	}
	for _, tc := range []struct {
		metric string
		window sourceWindow
		want   []ownerChunkBounds
	}{
		{"split", sourceWindow{2000, 2001}, []ownerChunkBounds{{1000, 3000}}},
		{"aligned", sourceWindow{ownerChunkRange - 1, ownerChunkRange + 1}, nil},
		{"late", sourceWindow{ownerChunkRange - 1, ownerChunkRange + 1}, []ownerChunkBounds{{ownerChunkRange - 20, ownerChunkRange + 20}}},
	} {
		req := prom.SelectRequest{Tenant: tenant, Start: tc.window.start, End: tc.window.end,
			Matchers: []prom.Matcher{{Name: "__name__", Type: "=", Value: tc.metric}}}
		for i, reader := range []*Reader{live, sealed, restarted, legacy} {
			selected, _, err := reader.SelectSourceChunks(ctx, req, prom.QueryLimits{}, 0)
			if err != nil {
				t.Fatal(err)
			}
			var got []ownerChunkBounds
			for _, row := range selected {
				for _, chunk := range row.Chunks {
					got = append(got, ownerChunkBounds{chunk.MinTimeMs, chunk.MaxTimeMs})
				}
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("stage %d, metric %s: source chunks %v, want %v", i, tc.metric, got, tc.want)
			}
		}
	}

}
