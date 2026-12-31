package prompart

import (
	"cmp"
	"context"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

// These winners were captured from Mimir 3.0.1 in full and single-timestamp
// remote reads. The stale and signed-zero cases use distinct chunk bounds.
func TestHistoricalConflictsMatchMimir(t *testing.T) {
	bucket, store := t.TempDir(), t.TempDir()
	float := func(start, end int64, bits uint64) chunks.Meta {
		return floatChunk(t, chunkenc.NewXORChunk(), pointBits{start, 0}, pointBits{5, bits}, pointBits{end, 0})
	}
	scalar := func(start, end int64, v float64) chunks.Meta {
		return float(start, end, math.Float64bits(v))
	}
	hist := func(start int64, count uint64, sum float64, floating bool) chunks.Meta {
		t.Helper()
		var c chunkenc.Chunk
		if floating {
			c = chunkenc.NewFloatHistogramChunk()
		} else {
			c = chunkenc.NewHistogramChunk()
		}
		app, err := c.Appender()
		if err != nil {
			t.Fatal(err)
		}
		for _, ts := range []int64{start, 5, 8} {
			var next chunkenc.Chunk
			if floating {
				h := &histogram.FloatHistogram{Count: float64(count), ZeroCount: float64(count), Sum: sum}
				next, _, app, err = app.AppendFloatHistogram(nil, 0, ts, h, false)
			} else {
				h := &histogram.Histogram{Count: count, ZeroCount: count, Sum: sum}
				next, _, app, err = app.AppendHistogram(nil, 0, ts, h, false)
			}
			if err != nil || next != nil {
				t.Fatalf("append native histogram: chunk=%v, err=%v", next, err)
			}
		}
		return chunks.Meta{Chunk: c, MinTime: start, MaxTime: 8}
	}
	type histogramValue struct {
		count, sum float64
		floating   bool
	}
	type testCase struct {
		name   string
		source []chunks.Meta
		bits   uint64
		hist   histogramValue
	}
	tests := []testCase{
		{name: "float_max", source: []chunks.Meta{scalar(2, 8, 8), scalar(1, 8, -2), scalar(3, 8, 7)}, bits: math.Float64bits(8)},
		{name: "float_negative", source: []chunks.Meta{scalar(2, 8, -8), scalar(3, 8, -2), scalar(1, 8, -4)}, bits: math.Float64bits(-2)},
		{name: "float_sparse", source: []chunks.Meta{scalar(2, 8, 8), floatChunk(t, chunkenc.NewXORChunk(), pointBits{2, 0}, pointBits{8, 0}), scalar(3, 7, 7)}, bits: math.Float64bits(8)},
		{name: "float_stale_first", source: []chunks.Meta{float(1, 8, value.StaleNaN), scalar(2, 8, 201), scalar(3, 8, 301)}, bits: value.StaleNaN},
		{name: "float_stale_late", source: []chunks.Meta{float(3, 8, value.StaleNaN), scalar(2, 8, 201), scalar(1, 8, 301)}, bits: math.Float64bits(301)},
		{name: "float_stale_shorter", source: []chunks.Meta{float(2, 7, value.StaleNaN), scalar(2, 8, 201)}, bits: value.StaleNaN},
		{name: "float_zero_earlier_chunk", source: []chunks.Meta{scalar(3, 8, 0), float(1, 8, 1<<63), scalar(2, 8, 0)}, bits: 1 << 63},
		{name: "hist_count_before_sum", source: []chunks.Meta{hist(1, 302, 101, false), hist(2, 202, 201, false), hist(3, 102, 301, false)}, hist: histogramValue{count: 302, sum: 101}},
		{name: "hist_sum_breaks_count_tie", source: []chunks.Meta{hist(1, 2, 301, false), hist(2, 2, 201, false), hist(3, 2, 101, false)}, hist: histogramValue{count: 2, sum: 301}},
		{name: "hist_over_scalar", source: []chunks.Meta{hist(1, 2, 101, false), scalar(2, 8, 201), float(3, 8, value.StaleNaN)}, hist: histogramValue{count: 2, sum: 101}},
		{name: "hist_float_over_integer", source: []chunks.Meta{hist(1, 2, 101, true), hist(2, 2, 201, false), hist(3, 2, 301, false)}, hist: histogramValue{count: 2, sum: 101, floating: true}},
	}
	slices.SortFunc(tests, func(a, b testCase) int { return cmp.Compare(a.name, b.name) })
	for i, id := range []byte{3, 1, 2} {
		var rows []testSeries
		for _, tc := range tests {
			if i < len(tc.source) {
				rows = append(rows, testSeries{
					labels: []prom.Label{{Name: prom.NameLabel, Value: tc.name}},
					chunks: []chunks.Meta{tc.source[i]},
				})
			}
		}
		src := writeSourceBlockID(t, ulid.ULID{15: id}, blockBounds{int64(i) - 3, 12 - int64(i)}, rows, nil)
		path := filepath.Join(bucket, filepath.Base(src))
		if err := os.Rename(src, path); err != nil {
			t.Fatal(err)
		}
		if _, err := ImportBatch(t.Context(), BatchImportOptions{
			Source: path, Root: store, Tenant: testTenant, BatchSeries: DefaultBatchSeries, PartBytes: DefaultPartBytes,
		}); err != nil {
			t.Fatal(err)
		}
	}
	file, err := OpenHistoryReader(t.Context(), map[string]string{testTenant: bucket})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := file.Close(); err != nil {
			t.Error(err)
		}
	})
	parts := openTestReader(t, store, ReaderOptions{BlocksCacheBytes: 1 << 20})
	for _, arm := range []struct {
		name       string
		selectRows func(context.Context, prom.SelectRequest, prom.QueryLimits) ([]prom.SelectSeries, error)
	}{
		{name: "file bucket", selectRows: file.SelectWithLimits},
		{name: "imported parts", selectRows: parts.SelectWithLimits},
	} {
		t.Run(arm.name, func(t *testing.T) {
			for _, window := range []struct{ start, end int64 }{{0, 9}, {5, 5}} {
				rows, err := arm.selectRows(t.Context(), prom.SelectRequest{
					Tenant: testTenant, Start: window.start, End: window.end,
				}, prom.QueryLimits{})
				if err != nil {
					t.Fatal(err)
				}
				if len(rows) != len(tests) {
					t.Fatalf("window %+v: got %d rows, want %d", window, len(rows), len(tests))
				}
				for i, row := range rows {
					tc := tests[i]
					if got := row.Labels.Get(prom.NameLabel); got != tc.name {
						t.Fatalf("row %d: metric %s, want %s", i, got, tc.name)
					}
					var atConflict []prom.SelectSample
					for _, p := range row.Samples {
						if p.Timestamp == 5 {
							atConflict = append(atConflict, p)
						}
					}
					if len(atConflict) != 1 {
						t.Fatalf("%s window %+v: got %d samples at timestamp 5", tc.name, window, len(atConflict))
					}
					p := atConflict[0]
					if tc.hist.count == 0 {
						if p.Histogram != nil || math.Float64bits(p.Value) != tc.bits {
							t.Errorf("%s window %+v: got %016x / %v, want %016x", tc.name, window, math.Float64bits(p.Value), p.Histogram, tc.bits)
						}
						continue
					}
					if p.Histogram == nil {
						t.Errorf("%s window %+v: histogram missing", tc.name, window)
						continue
					}
					var got histogramValue
					if h := p.Histogram.Int; h != nil {
						got = histogramValue{count: float64(h.Count), sum: h.Sum}
					} else if h := p.Histogram.Float; h != nil {
						got = histogramValue{count: h.Count, sum: h.Sum, floating: true}
					}
					if got != tc.hist {
						t.Errorf("%s window %+v: got %+v, want %+v", tc.name, window, got, tc.hist)
					}
				}
			}
		})
	}
}
