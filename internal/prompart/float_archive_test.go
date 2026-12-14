package prompart

import (
	"bytes"
	"errors"
	"math"
	"path/filepath"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

func TestFloatArchiveHistoryCutover(t *testing.T) {
	ctx := t.Context()
	cutover := int64(dayMS)
	name := string(prom.AppendValidatedName(nil, testTenant, "shared", nil))
	old := writeSourceBlockID(t, ulid.ULID{15: 1}, blockBounds{cutover - 2, cutover + 3}, []testSeries{{
		labels: []prom.Label{{Name: prom.NameLabel, Value: "shared"}},
		chunks: []chunks.Meta{floatChunk(t, chunkenc.NewXORChunk(),
			pointBits{cutover - 1, math.Float64bits(1)},
			pointBits{cutover, math.Float64bits(99)},
			pointBits{cutover + 1, math.Float64bits(99)})},
	}}, nil)
	history, err := OpenHistorySources(ctx, map[string]HistorySource{
		testTenant: {FileBucket: filepath.Dir(old), CutoverMS: &cutover},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer history.Close()
	reader := NewFloatReader(ReaderOptions{})
	defer reader.Close()
	cutoverReader, ok := history.CutoverReader(testTenant, reader)
	if !ok {
		t.Fatal("no combined history and writable reader")
	}
	root := t.TempDir()
	id := v2part.PartID{1}
	add := func(ts int64, value float64) FloatHead {
		t.Helper()
		head, _, err := PrepareArchiveFloatHead(map[string][]prom.WriteSeries{
			testTenant: {{Name: name, Data: []points.Point{{Timestamp: ts, Value: value}}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		reader.AppendFloatHead(head)
		return head
	}
	check := func(want ...float64) {
		t.Helper()
		req := prom.SelectRequest{Tenant: testTenant, Start: cutover - 1, End: cutover + 2}
		rows, err := cutoverReader.SelectWithLimits(ctx, req, prom.QueryLimits{})
		if err != nil || len(rows) != 1 || len(rows[0].Samples) != len(want) {
			t.Fatalf("read got %v, %v", rows, err)
		}
		for i, got := range rows[0].Samples {
			if got.Timestamp != cutover-1+int64(i) || got.Value != want[i] {
				t.Fatalf("sample %d: %+v, want %g", i, got, want[i])
			}
		}
		// The same carbonserver path also supplies packed selects.
		packed, err := cutoverReader.SelectPackedWithLimits(ctx, req, prom.QueryLimits{})
		if err != nil {
			t.Fatal(err)
		}
		var a, b bytes.Buffer
		if err := errors.Join(prom.WriteSelectResponse(ctx, &a, rows), prom.WriteSelectResponse(ctx, &b, packed)); err != nil {
			t.Fatal(err)
		}
		if a.Len() == 0 || b.Len() == 0 {
			t.Fatal("missing encoded select response")
		}
	}

	h := add(cutover, 2)
	check(1, 2)
	one, err := PublishFloatSeal(ctx, filepath.Join(root, "first"), id, 1, 1, h, false)
	if err != nil {
		t.Fatal(err)
	}
	reader.InstallFloatSeal(one, 0)
	h = add(cutover+1, 3)
	check(1, 2, 3)
	two, err := PublishFloatSeal(ctx, filepath.Join(root, "second"), id, 2, 2, h, false)
	if err != nil {
		t.Fatal(err)
	}
	reader.InstallFloatSeal(two, 0)
	add(cutover+2, 4)
	check(1, 2, 3, 4)

	archive, committed, err := PublishFloatArchive(ctx, filepath.Join(root, "archive"), id, 1, 2, []FloatSeal{one, two}, false, nil)
	if err != nil || !committed {
		t.Fatalf("archive committed=%v err=%v", committed, err)
	}
	if len(archive.blocks) != 1 || archive.blocks[0].manifest.SourceBounds != (sourceBounds{cutover, cutover + dayMS}) {
		t.Fatalf("unexpected archive day: %+v", archive.blocks)
	}
	if err := reader.InstallFloatArchive(archive, 2); err != nil {
		t.Fatal(err)
	}
	check(1, 2, 3, 4)
}
