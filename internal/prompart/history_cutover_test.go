package prompart

import (
	"bytes"
	"errors"
	"math"
	"path/filepath"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

func TestHistoryCutover(t *testing.T) {
	ctx := t.Context()
	const cutover int64 = 10
	makeSeries := func(metric string, points ...int64) testSeries {
		t.Helper()
		var bits []pointBits
		for i := 0; i < len(points); i += 2 {
			bits = append(bits, pointBits{points[i], math.Float64bits(float64(points[i+1]))})
		}
		return testSeries{
			labels: []prom.Label{{Name: prom.NameLabel, Value: metric}},
			chunks: []chunks.Meta{floatChunk(t, chunkenc.NewXORChunk(), bits...)},
		}
	}
	oldRows := []testSeries{makeSeries("archive_only", 11, 99), makeSeries("legacy", 8, 8), makeSeries("shared", 8, 8, 9, 9, 10, 90, 11, 91)}
	newRows := []testSeries{makeSeries("native_only", 9, 99), makeSeries("recent", 11, 11), makeSeries("shared", 8, 80, 9, 81, 10, 10, 11, 11)}
	old := writeSourceBlockID(t, ulid.ULID{15: 1}, blockBounds{8, 12}, oldRows, nil)
	recent := writeSourceBlockID(t, ulid.ULID{15: 2}, blockBounds{8, 12}, newRows, nil)
	oracle := writeSourceBlockID(t, ulid.ULID{15: 3}, blockBounds{8, 12}, []testSeries{
		makeSeries("legacy", 8, 8), makeSeries("recent", 11, 11), makeSeries("shared", 8, 8, 9, 9, 10, 10, 11, 11),
	}, nil)
	root := t.TempDir()
	if _, err := ImportBatch(ctx, BatchImportOptions{Source: recent, Root: root, Tenant: testTenant, BatchSeries: 8, PartBytes: DefaultPartBytes}); err != nil {
		t.Fatal(err)
	}
	native := openTestReader(t, root, ReaderOptions{})
	cutoverSetting := cutover
	history, err := OpenHistorySources(ctx, map[string]HistorySource{
		testTenant: {FileBucket: filepath.Dir(old), CutoverMS: &cutoverSetting},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = history.Close() })
	cutoverSetting++ // The serving snapshot owns the configured value.
	reader, ok := history.CutoverReader(testTenant, native)
	if !ok || reader.cutoverMS != cutover {
		t.Fatalf("mount = %+v, %v", reader, ok)
	}
	if _, ok := history.CutoverReader("another.tenant", native); ok {
		t.Fatal("cutover leaked to another tenant")
	}
	baseline, err := OpenHistoryReader(ctx, map[string]string{testTenant: filepath.Dir(oracle)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = baseline.Close() })
	for _, tc := range []struct {
		name       string
		start, end int64
		windowed   bool
	}{
		{"below", 8, 9, false}, {"before", 9, 9, false}, {"boundary", 10, 10, false},
		{"after", 11, 11, false}, {"above", 10, 11, false}, {"spanning", 8, 11, false},
		{"lookback past cutover", 8, 11, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := prom.SelectRequest{Tenant: testTenant, Start: tc.start, End: tc.end}
			if tc.windowed {
				req.Mode, req.EvalStart, req.EvalEnd, req.Lookback = publicprom.SelectLatest, 11, 11, 3
			}
			want, err := baseline.SelectWithLimits(ctx, req, prom.QueryLimits{})
			if err != nil {
				t.Fatal(err)
			}
			for _, selectRows := range []func() ([]prom.SelectSeries, error){
				func() ([]prom.SelectSeries, error) { return reader.SelectWithLimits(ctx, req, prom.QueryLimits{}) },
				func() ([]prom.SelectSeries, error) {
					return reader.SelectPackedWithLimits(ctx, req, prom.QueryLimits{})
				},
			} {
				got, err := selectRows()
				var a, b bytes.Buffer
				if err := errors.Join(err, prom.WriteSelectResponse(ctx, &a, got), prom.WriteSelectResponse(ctx, &b, want)); err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(a.Bytes(), b.Bytes()) {
					t.Fatalf("cutover response differs from stitched data: got %x want %x", a.Bytes(), b.Bytes())
				}
			}
		})
	}

	req := prom.SelectRequest{Tenant: testTenant, Start: 8, End: 11,
		Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "shared", Type: "="}}}
	limits := prom.QueryLimits{MaxFetchedSeries: 1, MaxFetchedChunks: 2, MaxSamples: 4}
	if rows, err := reader.SelectWithLimits(ctx, req, limits); err != nil || len(rows) != 1 || len(rows[0].Samples) != 4 {
		t.Fatalf("shared series must be charged once: %v, %v", rows, err)
	}
	checkLimit := func(err error, reason string, cap int64) {
		t.Helper()
		var limit *prom.QueryLimitError
		if !errors.As(err, &limit) || limit.Reason != reason || limit.Limit != cap {
			t.Fatalf("got %v, want %s at %d", err, reason, cap)
		}
	}
	for _, tc := range []struct {
		limits prom.QueryLimits
		reason string
		cap    int64
	}{
		{prom.QueryLimits{MaxFetchedChunks: 1}, prom.FetchedChunksLimit, 1},
		{prom.QueryLimits{MaxSamples: 3}, prom.FetchedSamplesLimit, 3},
	} {
		rows, err := reader.SelectWithLimits(ctx, req, tc.limits)
		if rows != nil {
			t.Fatal("limit returned partial rows")
		}
		checkLimit(err, tc.reason, tc.cap)
	}
	_, n, err := reader.SelectWithChunkBytes(ctx, req, limits, 1<<20)
	if err != nil || n <= 1 {
		t.Fatalf("shared chunk bytes = %d, %v", n, err)
	}
	_, _, err = reader.SelectWithChunkBytes(ctx, req, limits, n-1)
	checkLimit(err, prom.FetchedChunkBytesLimit, n-1)
	_, err = reader.DiscoverLabels(ctx, req, prom.QueryLimits{MaxFetchedSeries: 1})
	checkLimit(err, prom.FetchedSeriesLimit, 1)
	_, err = reader.CardinalityLabels(ctx, req, 1)
	checkLimit(err, prom.FetchedSeriesLimit, 1)
	keys, err := reader.CardinalityLabels(ctx, req, 2)
	if err != nil || len(keys) != 1 || !labels.Equal(keys[0], labels.FromStrings(prom.NameLabel, "shared")) {
		t.Fatalf("cardinality = %v, %v", keys, err)
	}
	req.Matchers = nil
	req.Label = prom.NameLabel
	values, err := reader.DiscoverLabels(ctx, req, prom.QueryLimits{})
	if err != nil || !slices.Equal(values, []string{"archive_only", "legacy", "native_only", "recent", "shared"}) {
		t.Fatalf("block-scoped label values = %v, %v", values, err)
	}
	req.Label = ""
	rows, err := reader.SelectWithLimits(ctx, req, prom.QueryLimits{MaxFetchedSeries: 3})
	if err != nil || len(rows) != 3 {
		t.Fatalf("three distinct series across both sources: %v, %v", rows, err)
	}
	_, err = reader.SelectWithLimits(ctx, req, prom.QueryLimits{MaxFetchedSeries: 2})
	checkLimit(err, prom.FetchedSeriesLimit, 2)
}
