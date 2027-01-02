package prompart

import (
	"bytes"
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/storage"
)

func activeTestSeries(tenant, metric, rack string, data ...points.Point) prom.WriteSeries {
	var extra []prom.Label
	if rack != "" {
		extra = append(extra, prom.Label{Name: "rack", Value: rack})
	}
	return prom.WriteSeries{Name: string(prom.AppendValidatedName(nil, tenant, metric, extra)), Data: data}
}

func publishActiveTestSeal(t *testing.T, dir string, id v2part.PartID, seq uint64, batches map[string][]prom.WriteSeries) FloatSeal {
	t.Helper()
	head, _, err := PrepareFloatHead(batches)
	if err != nil {
		t.Fatal(err)
	}
	seal, err := PublishFloatSeal(t.Context(), dir, id, seq, seq, head, true)
	if err != nil {
		t.Fatal(err)
	}
	return seal
}

func activeTestResponse(t *testing.T, rows []prom.SelectSeries) []byte {
	t.Helper()
	var response bytes.Buffer
	if err := prom.WriteSelectResponse(t.Context(), &response, rows); err != nil {
		t.Fatal(err)
	}
	return response.Bytes()
}

func TestActiveSealSelectMatchesPartScan(t *testing.T) {
	t.Parallel()
	opts := ReaderOptions{BlocksCacheBytes: 1 << 20, PostingsCacheBytes: 1 << 20}
	indexed, legacy := NewFloatReader(opts), NewFloatReader(opts)
	legacy.activePostings.budget = 0
	t.Cleanup(func() {
		if err := errors.Join(indexed.Close(), legacy.Close()); err != nil {
			t.Error(err)
		}
	})
	const tenant = "test"
	root, id := t.TempDir(), v2part.PartID{1}
	stale := math.Float64frombits(value.StaleNaN)
	late := activeTestSeries(tenant, "a", "east", points.Point{Timestamp: 12, Value: 4}, points.Point{Timestamp: 20, Value: stale})
	late.Late = prom.NewLateSamples([]int64{12})
	head := []map[string][]prom.WriteSeries{
		{
			tenant: {
				activeTestSeries(tenant, "a", "east", points.Point{Timestamp: 10, Value: 1}, points.Point{Timestamp: 12, Value: 2}),
				activeTestSeries(tenant, "b", "", points.Point{Timestamp: 11, Value: 3}),
			},
			"other": {activeTestSeries("other", "a", "east", points.Point{Timestamp: 10, Value: 77})},
		},
		{
			tenant: {
				late,
				activeTestSeries(tenant, "a", "west", points.Point{Timestamp: 17, Value: 5}),
			},
		},
		{
			tenant: {
				activeTestSeries(tenant, "a", "east", points.Point{Timestamp: 20, Value: 6}),
				activeTestSeries(tenant, "b", "west", points.Point{Timestamp: 22, Value: 7}),
			},
		},
	}
	for i, batch := range head {
		seq := uint64(i + 1)
		path := filepath.Join(root, string(rune('a'+i)))
		indexed.InstallFloatSeal(publishActiveTestSeal(t, path, id, seq, batch), 0)
		seal, err := OpenFloatSeal(t.Context(), path, id, seq, seq, true)
		if err != nil {
			t.Fatal(err)
		}
		legacy.InstallFloatSeal(seal, 0)
	}
	cases := []struct {
		name, tenant string
		labelsOnly   bool
		matchers     []prom.Matcher
		start, end   int64
		keep         bool
		limits       prom.QueryLimits
		cap          int64
	}{
		{name: "ordered grouping", tenant: tenant, start: 10, end: 18, matchers: []prom.Matcher{{Name: "__name__", Type: "=", Value: "a"}}},
		{name: "overlap and staleness", tenant: tenant, start: 10, end: 30, matchers: []prom.Matcher{{Name: "__name__", Type: "=~", Value: "a|b"}}},
		{name: "empty label negation", tenant: tenant, start: 10, end: 30, matchers: []prom.Matcher{{Name: "__name__", Type: "!=", Value: "a"}, {Name: "rack", Type: "!~", Value: "west"}}},
		{name: "tenant isolation", tenant: "other", start: 10, end: 30, matchers: []prom.Matcher{{Name: "__name__", Type: "=", Value: "a"}}},
		{name: "label membership", tenant: tenant, start: 10, end: 30, labelsOnly: true, matchers: []prom.Matcher{{Name: "__name__", Type: "=~", Value: "a|b"}}},
		{name: "label chunk limit", tenant: tenant, start: 10, end: 30, labelsOnly: true, limits: prom.QueryLimits{MaxFetchedChunks: 1}, matchers: []prom.Matcher{{Name: "__name__", Type: "=~", Value: "a|b"}}},
		{name: "source membership", tenant: tenant, start: 12, end: 19, keep: true, matchers: []prom.Matcher{{Name: "__name__", Type: "=", Value: "a"}}},
		{name: "source bytes", tenant: tenant, start: 10, end: 30, cap: 1 << 20, matchers: []prom.Matcher{{Name: "__name__", Type: "=~", Value: "a|b"}}},
		{name: "simultaneous quota limits", tenant: tenant, start: 10, end: 30, limits: prom.QueryLimits{MaxFetchedSeries: 1, MaxFetchedChunks: 1}, matchers: []prom.Matcher{{Name: "__name__", Type: "=~", Value: "a|b"}}},
		{name: "chunk byte rejection", tenant: tenant, start: 10, end: 30, cap: 1, matchers: []prom.Matcher{{Name: "__name__", Type: "=", Value: "a"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := prom.SelectRequest{Tenant: tc.tenant, Start: tc.start, End: tc.end, Matchers: tc.matchers, KeepSourceSeries: tc.keep, LabelsOnly: tc.labelsOnly}
			want, wantBytes, wantErr := legacy.SelectWithChunkBytes(t.Context(), req, tc.limits, tc.cap)
			for _, round := range []string{"cold", "warm"} {
				got, gotBytes, gotErr := indexed.SelectWithChunkBytes(t.Context(), req, tc.limits, tc.cap)
				if wantErr != nil || gotErr != nil {
					var a, b *prom.QueryLimitError
					if !errors.As(wantErr, &a) || !errors.As(gotErr, &b) || *a != *b || gotBytes != wantBytes {
						t.Fatalf("%s indexed (%d, %v), part scan (%d, %v)", round, gotBytes, gotErr, wantBytes, wantErr)
					}
					continue
				}
				if len(want) == 0 || gotBytes != wantBytes || !bytes.Equal(activeTestResponse(t, got), activeTestResponse(t, want)) {
					t.Fatalf("%s indexed %v (%d bytes), part scan %v (%d bytes)", round, got, gotBytes, want, wantBytes)
				}
			}
		})
	}
}

// spec: Appending 1 writable Prometheus seal reuses the preceding seal's cached selector postings.
func TestPerfActivePostingsFollowRecoveryAppendAndRetirement(t *testing.T) {
	t.Parallel()
	opts := ReaderOptions{BlocksCacheBytes: 1 << 20, PostingsCacheBytes: 1 << 20}
	const tenant = "test"
	root, id := t.TempDir(), v2part.PartID{1}
	indexes := t.TempDir()
	makeSeal := func(seq uint64, dir string) FloatSeal {
		return publishActiveTestSeal(t, dir, id, seq, map[string][]prom.WriteSeries{
			tenant: {activeTestSeries(tenant, "a", "", points.Point{Timestamp: int64(seq), Value: float64(seq)})},
		})
	}
	dir := filepath.Join(root, "seal")
	initial := makeSeal(1, dir)
	if err := WriteFloatSealIndexes(t.Context(), indexes, initial, false); err != nil {
		t.Fatal(err)
	}
	if err := initial.Close(); err != nil {
		t.Fatal(err)
	}

	for _, missing := range []bool{false, true} {
		name := "checkpoint"
		if missing {
			name = "canonical"
		}
		t.Run(name, func(t *testing.T) {
			seal, err := OpenCompactCheckpointFloatSeal(t.Context(), dir, indexes, id, 1, 1, true)
			if err != nil {
				t.Fatal(err)
			}
			if missing {
				if err := os.Remove(seal.blocks[0].parts[0].floatLazy.index); err != nil {
					t.Fatal(err)
				}
			}
			r := NewFloatReader(opts)
			t.Cleanup(func() {
				if err := r.Close(); err != nil {
					t.Error(err)
				}
			})
			r.InstallFloatSeal(seal, 0)
			req := prom.SelectRequest{Tenant: tenant, Start: 1, End: 3, Matchers: []prom.Matcher{{Name: "__name__", Type: "=", Value: "a"}}}
			first, err := r.Select(t.Context(), req)
			if err != nil || len(first) != 1 || len(first[0].Samples) != 1 {
				t.Fatalf("first read: %v, %v", first, err)
			}
			if _, err := r.Select(t.Context(), req); err != nil {
				t.Fatal(err)
			}

			snapshot, plan, err := r.pinSelect(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if snapshot != nil {
					r.mu.RUnlock()
				}
			}()
			part := &snapshot[0].parts[0]
			cacheKey := activePostingsKey{tenant, plan.postingsID}
			old, ok := r.activePostings.get(cacheKey)
			if !ok || len(old.parts[part.desc.Part]) != 1 {
				t.Fatal("expected postings for the recovered and opened seal")
			}
			second := makeSeal(2, filepath.Join(root, name+"-live"))
			started, finished := make(chan struct{}), make(chan struct{})
			go func() {
				close(started)
				r.InstallFloatSeal(second, 0)
				close(finished)
			}()
			<-started
			var pinned []prom.SelectSeries
			err = r.visitPinnedSelect(t.Context(), req, snapshot, plan, &queryAccounting{}, func(sets []storage.SeriesSet, _ selectPlan, w *publicprom.ReadWindows) error {
				var err error
				pinned, err = collectSelectRows(t.Context(), sets, req, false, w)
				return err
			})
			if err != nil || !bytes.Equal(activeTestResponse(t, first), activeTestResponse(t, pinned)) {
				t.Fatalf("pinned read changed: %v, %v", pinned, err)
			}
			r.mu.RUnlock()
			snapshot = nil
			<-finished
			appended, err := r.Select(t.Context(), req)
			if err != nil || len(appended) != 1 || len(appended[0].Samples) != 2 {
				t.Fatalf("post-append read: %v, %v", appended, err)
			}
			extended, ok := r.activePostings.get(cacheKey)
			if !ok || extended.seals != 2 || len(extended.parts[part.desc.Part]) != 1 || &extended.parts[part.desc.Part][0] != &old.parts[part.desc.Part][0] {
				t.Fatal("appending a seal did not reuse the previous postings")
			}
			if err := r.ExpireFloatParts(map[v2part.PartID]struct{}{part.desc.Part: {}}); err != nil {
				t.Fatal(err)
			}
			r.InstallFloatSeal(makeSeal(3, filepath.Join(root, name+"-replacement")), 0)
			after, err := r.Select(t.Context(), req)
			if err != nil || len(after) != 1 || len(after[0].Samples) != 2 ||
				after[0].Samples[0].Timestamp != 2 || after[0].Samples[1].Timestamp != 3 {
				t.Fatalf("post-retirement read with same seal count: %v, %v", after, err)
			}
		})
	}
}
