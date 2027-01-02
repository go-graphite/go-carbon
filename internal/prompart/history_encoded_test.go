package prompart

import (
	"bytes"
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

// spec: An encoded Prometheus history Select across 3 overlapping blocks returns 0 eagerly materialized sample slices.
func TestPerfEncodedHistoryMatchesEager(t *testing.T) {
	bucket := t.TempDir()
	alpha := []prom.Label{{Name: prom.NameLabel, Value: "alpha"}, {Name: "optional", Value: ""}}
	hist := []prom.Label{{Name: prom.NameLabel, Value: "hist"}}
	for _, block := range []string{
		importFixture(t),
		writeSourceBlockID(t, ulid.ULID{15: 2}, blockBounds{-5, 20}, []testSeries{
			{labels: alpha, chunks: []chunks.Meta{
				floatChunk(t, chunkenc.NewXORChunk(), pointBits{-5, 0}, pointBits{0, math.Float64bits(9)},
					pointBits{3, math.Float64bits(42)}, pointBits{8, value.StaleNaN}, pointBits{15, 99}),
			}},
			{labels: hist, chunks: []chunks.Meta{encodedHistoryHistogram(t, -3, 5, 16, 1)}},
		}, nil),
		writeSourceBlockID(t, ulid.ULID{15: 3}, blockBounds{-4, 20}, []testSeries{
			{labels: alpha, chunks: []chunks.Meta{
				floatChunk(t, chunkenc.NewXORChunk(), pointBits{-4, 0}, pointBits{3, value.StaleNaN},
					pointBits{8, math.Float64bits(8)}, pointBits{10, 0}),
			}},
			{labels: hist, chunks: []chunks.Meta{encodedHistoryHistogram(t, -2, 5, 18, 10)}},
		}, nil),
	} {
		if err := os.Rename(block, filepath.Join(bucket, filepath.Base(block))); err != nil {
			t.Fatal(err)
		}
	}
	reader, err := OpenHistoryReader(t.Context(), map[string]string{testTenant: bucket})
	if err != nil {
		t.Fatal(err)
	}

	var cases []struct {
		got, want []prom.SelectSeries
	}
	for _, window := range []sourceWindow{{-6, 12}, {0, 8}, {4, 4}, {8, 8}, {8, 9}, {100, 110}} {
		for _, keepEmpty := range []bool{false, true} {
			req := prom.SelectRequest{Tenant: testTenant, Start: window.start, End: window.end, KeepSourceSeries: keepEmpty}
			limits := prom.QueryLimits{MaxFetchedChunks: 100, MaxFetchedSeries: 100, MaxSamples: 100}
			got, gotBytes, handled, err := reader.SelectEncodedHistory(t.Context(), req, limits, 1<<20)
			if err != nil || !handled {
				t.Fatalf("encoded Select %v: handled=%v error=%v", req, handled, err)
			}
			want, wantBytes, err := reader.SelectWithChunkBytes(t.Context(), req, limits, 1<<20)
			if err != nil || gotBytes != wantBytes {
				t.Fatalf("eager Select %v: bytes %d vs %d error=%v", req, gotBytes, wantBytes, err)
			}
			cases = append(cases, struct{ got, want []prom.SelectSeries }{got, want})
		}
	}

	req := prom.SelectRequest{Tenant: testTenant, Start: -6, End: 12}
	for _, limits := range []prom.QueryLimits{{MaxFetchedSeries: 1}, {MaxFetchedChunks: 1}, {MaxSamples: 1}} {
		_, _, handled, gotErr := reader.SelectEncodedHistory(t.Context(), req, limits, 0)
		_, wantErr := reader.SelectWithLimits(t.Context(), req, limits)
		var got, want *prom.QueryLimitError
		if !handled || !errors.As(gotErr, &got) || !errors.As(wantErr, &want) || *got != *want {
			t.Fatalf("limits %+v: handled=%v got %v, want %v", limits, handled, gotErr, wantErr)
		}
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}

	for _, tc := range cases {
		if len(tc.got) != len(tc.want) {
			t.Fatalf("series counts %d vs %d", len(tc.got), len(tc.want))
		}
		for i, got := range tc.got {
			want := tc.want[i]
			if !labels.Equal(got.Labels, want.Labels) || got.Samples != nil ||
				(got.Encoded == nil) != (len(want.Samples) == 0) {
				t.Fatalf("unexpected encoded row for %s: %+v", want.Labels, got)
			}
			if got.Encoded == nil {
				continue
			}
			// Two consumers advance independently after the bucket is closed.
			t.Run(got.Labels.String(), func(t *testing.T) {
				for range 2 {
					t.Run("scan", func(t *testing.T) {
						t.Parallel()
						checkEncodedHistoryIterator(t, got.Encoded.Iterator(nil), want.Samples)
					})
				}
			})
			it := got.Encoded.Iterator(nil)
			checkEncodedHistoryIterator(t, it, want.Samples)
			it = got.Encoded.Iterator(it)
			middle := len(want.Samples) / 2
			ts := want.Samples[middle].Timestamp
			if it.Seek(ts) != importedSample(want.Samples[middle]).Type() || it.AtT() != ts ||
				it.Seek(math.MinInt64) != importedSample(want.Samples[middle]).Type() {
				t.Fatalf("Seek(%d) returned %d", ts, it.AtT())
			}
			for _, point := range want.Samples[middle+1:] {
				if it.Next() != importedSample(point).Type() || it.AtT() != point.Timestamp {
					t.Fatalf("Next after Seek: got %d, want %d", it.AtT(), point.Timestamp)
				}
			}
		}
	}
}

func checkEncodedHistoryIterator(t *testing.T, it chunkenc.Iterator, want []prom.SelectSample) {
	t.Helper()
	var got []prom.SelectSample
	for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
		got = append(got, sampleFromIterator(it, typ))
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if !slices.EqualFunc(got, want, sameEncodedHistorySample) {
		t.Fatalf("iterator differs: got %+v, want %+v", got, want)
	}
	last := want[len(want)-1]
	if it.Seek(last.Timestamp) != chunkenc.ValNone || it.Next() != chunkenc.ValNone ||
		!sameEncodedHistorySample(sampleFromIterator(it, importedSample(last).Type()), last) {
		t.Fatalf("exhausted iterator did not retain the last sample at %d", last.Timestamp)
	}
}

func sameEncodedHistorySample(a, b prom.SelectSample) bool {
	if a.Timestamp != b.Timestamp || a.StartTimestamp != b.StartTimestamp ||
		math.Float64bits(a.Value) != math.Float64bits(b.Value) ||
		(a.Histogram == nil) != (b.Histogram == nil) {
		return false
	}
	if a.Histogram == nil {
		return true
	}
	av, ae := a.Histogram.Marshal()
	bv, be := b.Histogram.Marshal()
	return ae == nil && be == nil && bytes.Equal(av, bv)
}

func encodedHistoryHistogram(t *testing.T, start, middle, end int64, count float64) chunks.Meta {
	t.Helper()
	chunk := chunkenc.NewFloatHistogramChunk()
	app, err := chunk.Appender()
	if err != nil {
		t.Fatal(err)
	}
	for i, ts := range []int64{start, middle, end} {
		h := &histogram.FloatHistogram{Count: count + float64(i), Sum: float64(i), ZeroCount: count + float64(i)}
		var newChunk chunkenc.Chunk
		newChunk, _, app, err = app.AppendFloatHistogram(nil, 0, ts, h, false)
		if err != nil || newChunk != nil {
			t.Fatalf("append histogram: chunk=%v err=%v", newChunk, err)
		}
	}
	return chunks.Meta{Chunk: chunk, MinTime: start, MaxTime: end}
}

func TestEncodedHistoryValidatesChunkBeforeReturning(t *testing.T) {
	chunk := floatChunk(t, chunkenc.NewXORChunk(), pointBits{2, 0}, pointBits{4, 0})
	chunk.MaxTime = 5 // Valid CRC and index coordinates, inconsistent decoded bounds.
	block := writeSourceBlock(t, blockBounds{0, 10}, []testSeries{
		{labels: []prom.Label{{Name: prom.NameLabel, Value: "broken"}}, chunks: []chunks.Meta{chunk}},
	}, nil)
	reader, err := OpenHistoryReader(t.Context(), map[string]string{testTenant: filepath.Dir(block)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 10}
	rows, _, handled, got := reader.SelectEncodedHistory(t.Context(), req, prom.QueryLimits{}, 0)
	_, want := reader.SelectWithLimits(t.Context(), req, prom.QueryLimits{})
	if rows != nil || !handled || got == nil || want == nil || got.Error() != want.Error() ||
		!strings.Contains(got.Error(), "last sample does not match indexed chunk bounds") {
		t.Fatalf("encoded rows=%v handled=%v err=%v; eager err=%v", rows, handled, got, want)
	}
}
