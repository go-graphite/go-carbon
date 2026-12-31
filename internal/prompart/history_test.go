package prompart

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/mimirblocks"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

func TestHistorySelectMatchesTSDB(t *testing.T) {
	bucket := t.TempDir()
	blockA := importFixture(t)
	blockB := writeSourceBlockID(t, ulid.ULID{15: 2}, blockBounds{0, 20}, []testSeries{
		{
			labels: []prom.Label{{Name: prom.NameLabel, Value: "alpha"}, {Name: "optional", Value: ""}},
			chunks: []chunks.Meta{floatChunk(t, chunkenc.NewXORChunk(), pointBits{0, 0x7ff800000000003a}, pointBits{15, 99})},
		},
		{
			labels: []prom.Label{{Name: prom.NameLabel, Value: "delta"}, {Name: "optional", Value: "west"}},
			times:  [][]int64{{1, 15}},
		},
	}, nil)
	var sources [][]oracleSeries
	for _, block := range []string{blockA, blockB} {
		dir := filepath.Join(bucket, filepath.Base(block))
		if err := os.Rename(block, dir); err != nil {
			t.Fatal(err)
		}
		sources = append(sources, readTSDBOracle(t, dir))
	}
	history, err := OpenHistoryReader(t.Context(), map[string]string{testTenant: bucket})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := history.Close(); err != nil {
			t.Error(err)
		}
	})

	for _, tc := range []struct {
		name       string
		start, end int64
		matchers   []prom.Matcher
	}{
		{name: "overlap and both endpoints", start: -10, end: 15},
		{name: "inclusive endpoint", start: 15, end: 15},
		{name: "tombstones", start: 1, end: 2},
		{name: "chunk without samples in window", start: 8, end: 9},
		{name: "exclusive block end", start: 20, end: 20},
		{name: "metric set", start: -10, end: 15, matchers: []prom.Matcher{{Name: prom.NameLabel, Type: "=~", Value: "delta|alpha"}}},
		{name: "absent or empty", start: -10, end: 15, matchers: []prom.Matcher{{Name: "optional", Type: "=", Value: ""}}},
		{name: "negative empty regexp", start: -10, end: 15, matchers: []prom.Matcher{{Name: "optional", Type: "!~", Value: "|east"}}},
		{name: "missing label and complement", start: -10, end: 15, matchers: []prom.Matcher{
			{Name: "optional", Type: "!=", Value: "west"}, {Name: prom.NameLabel, Type: "!~", Value: "beta|gamma"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := prom.SelectRequest{Tenant: testTenant, Start: tc.start, End: tc.end, Matchers: tc.matchers}
			matchers, err := req.CompileMatchers()
			if err != nil {
				t.Fatal(err)
			}
			want := readMergedOracle(t, tc.start, tc.end, matchers, sources...)
			rows, err := history.SelectWithLimits(t.Context(), req, prom.QueryLimits{})
			if err != nil || !equalRawTestRows(rawTestRows(rows), want) {
				t.Fatalf("Select = %+v, %v, TSDB = %+v", rawTestRows(rows), err, want)
			}
			packed, err := history.SelectPackedWithLimits(t.Context(), req, prom.QueryLimits{})
			if err != nil {
				t.Fatal(err)
			}
			var ordinary, columns bytes.Buffer
			if err := prom.WriteSelectResponse(t.Context(), &ordinary, rows); err != nil {
				t.Fatal(err)
			}
			if err := prom.WriteSelectResponse(t.Context(), &columns, packed); err != nil || !bytes.Equal(ordinary.Bytes(), columns.Bytes()) {
				t.Fatalf("packed wire differs, err = %v", err)
			}
		})
	}

	req := prom.SelectRequest{Tenant: testTenant, Start: -10, End: 15}
	for _, tc := range []struct {
		limits prom.QueryLimits
		reason string
	}{
		{prom.QueryLimits{MaxFetchedSeries: 1}, prom.FetchedSeriesLimit},
		{prom.QueryLimits{MaxFetchedChunks: 1}, prom.FetchedChunksLimit},
		{prom.QueryLimits{MaxSamples: 1}, prom.FetchedSamplesLimit},
	} {
		rows, err := history.SelectWithLimits(t.Context(), req, tc.limits)
		var limit *prom.QueryLimitError
		if rows != nil || !errors.As(err, &limit) || limit.Reason != tc.reason {
			t.Errorf("limit %s: rows %v, error %v", tc.reason, rows, err)
		}
	}
	req.Tenant = "example.other"
	rows, err := history.SelectWithLimits(t.Context(), req, prom.QueryLimits{})
	if err != nil || len(rows) != 0 {
		t.Fatalf("unmounted tenant = %v, %v", rows, err)
	}
}

func TestHistoryDiscoveryMatchesTSDB(t *testing.T) {
	block := importFixture(t)
	history, err := OpenHistoryReader(t.Context(), map[string]string{testTenant: filepath.Dir(block)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = history.Close() })
	ir, err := index.NewFileReader(filepath.Join(block, "index"), index.DecodePostingsRaw)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ir.Close() })

	for _, name := range []string{"", prom.NameLabel, "optional", "absent"} {
		var want []string
		if name == "" {
			want, err = ir.LabelNames(t.Context())
		} else {
			want, err = ir.SortedLabelValues(t.Context(), name, nil)
		}
		if err != nil {
			t.Fatal(err)
		}
		// At -10 only alpha has a sample. Label discovery considers the index
		// for the entire overlapping block, including fully deleted series.
		req := prom.SelectRequest{Tenant: testTenant, Start: -10, End: -10, Label: name}
		got, err := history.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
		if err != nil || !slices.Equal(got, want) {
			t.Errorf("label %q = %q, %v, TSDB = %q", name, got, err, want)
		}
	}

	req := prom.SelectRequest{Tenant: testTenant, Start: 1, End: 2, LabelsOnly: true}
	rows, err := history.SelectWithLimits(t.Context(), req, prom.QueryLimits{MaxFetchedChunks: 1})
	var limit *prom.QueryLimitError
	if !errors.As(err, &limit) || limit.Reason != prom.FetchedChunksLimit {
		t.Fatalf("series discovery chunk references: %+v, %v", rows, err)
	}
	rows, err = history.SelectWithLimits(t.Context(), req, prom.QueryLimits{MaxSamples: 1})
	if err != nil || len(rows) != 1 || rows[0].Labels.Get(prom.NameLabel) != "alpha" || len(rows[0].Samples) != 0 {
		t.Fatalf("series discovery over partially and fully deleted chunks: %+v, %v", rows, err)
	}
	req.Matchers = []prom.Matcher{{Name: "optional", Type: "=", Value: ""}}
	req.Label = "optional"
	got, err := history.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
	if err != nil || !slices.Equal(got, []string{""}) {
		t.Fatalf("empty value and absent label = %q, %v", got, err)
	}
	req.Label = ""
	got, err = history.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
	if err != nil || !slices.Equal(got, []string{prom.NameLabel, "optional"}) {
		t.Fatalf("filtered names = %q, %v", got, err)
	}
	req.Matchers = []prom.Matcher{{Name: prom.NameLabel, Type: "=", Value: "gamma"}}
	got, err = history.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
	if err != nil || !slices.Equal(got, []string{prom.NameLabel}) {
		t.Fatalf("filtered names with match in block outside window = %q, %v", got, err)
	}
	req.Tenant = "example.other"
	got, err = history.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
	if err != nil || len(got) != 0 {
		t.Fatalf("unmounted tenant discovery = %q, %v", got, err)
	}
}

func TestHistoryPinsImmutableInput(t *testing.T) {
	block := importFixture(t)
	before := blockFiles(t, block)
	history, err := OpenHistoryReader(t.Context(), map[string]string{testTenant: filepath.Dir(block)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = history.Close() })
	if !maps.Equal(before, blockFiles(t, block)) {
		t.Fatal("opening file history changed the block")
	}
	if err := os.Rename(block, filepath.Join(t.TempDir(), filepath.Base(block))); err != nil {
		t.Fatal(err)
	}
	req := prom.SelectRequest{Tenant: testTenant, Start: -10, End: -10}
	rows, err := history.SelectWithLimits(t.Context(), req, prom.QueryLimits{})
	if err != nil || len(rows) != 1 {
		t.Fatalf("select after moving opened block = %+v, %v", rows, err)
	}
	if err := history.Close(); err != nil {
		t.Fatal(err)
	}
	want := labels.FromStrings(prom.NameLabel, "alpha", "optional", "")
	if !labels.Equal(rows[0].Labels, want) {
		t.Fatalf("labels after reader close = %s", rows[0].Labels)
	}
	if _, err := history.SelectWithLimits(t.Context(), req, prom.QueryLimits{}); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("select after close = %v", err)
	}
}

func TestMountedHistoryCloseWaitsForConcurrentQueries(t *testing.T) {
	block := importFixture(t)
	history, err := OpenHistoryReader(t.Context(), map[string]string{testTenant: filepath.Dir(block)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = history.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	req := prom.SelectRequest{Tenant: testTenant, Start: -10, End: 15}
	const queries = 2
	entered := make(chan struct{}, queries)
	release := make(chan struct{})
	done := make(chan error, queries)
	for range queries {
		go func() {
			done <- history.visitSelectBlocks(ctx, req, func(plan selectPlan, blocks []*mimirblocks.Block) error {
				entered <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
				if len(blocks) != 1 {
					return fmt.Errorf("got %d blocks", len(blocks))
				}
				rows, err := selectHistoryBlock(ctx, blocks[0], plan, &queryAccounting{})
				if err == nil && len(rows) == 0 {
					return errors.New("concurrent query returned no series")
				}
				return err
			})
		}()
	}
	for range queries {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	closed := make(chan error, 1)
	go func() { closed <- history.Close() }()
	// TryRLock fails once Close is queued behind the existing readers.
	for history.mu.TryRLock() {
		history.mu.RUnlock()
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		runtime.Gosched()
	}
	close(release)
	for range queries {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if _, err := history.SelectWithLimits(ctx, req, prom.QueryLimits{}); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Select after closing = %v", err)
	}
}

func TestHistoryGroupedCounterRange(t *testing.T) {
	bucket := t.TempDir()
	series := func(id, le string, chunks ...chunks.Meta) testSeries {
		return testSeries{
			labels: []prom.Label{{Name: prom.NameLabel, Value: "requests_bucket"}, {Name: "id", Value: id}, {Name: "le", Value: le}},
			chunks: chunks,
		}
	}
	floats := func(points ...pointBits) chunks.Meta {
		return floatChunk(t, chunkenc.NewXORChunk(), points...)
	}
	point := func(ts int64, v float64) pointBits {
		return pointBits{ts, math.Float64bits(v)}
	}

	left := writeSourceBlockIn(t, bucket, ulid.ULID{15: 1}, blockBounds{0, 100}, []testSeries{
		series("a", "1", floats(point(0, 3), point(10, 5), point(30, 8), point(80, 14), point(90, 100))),
		series("b", "1", floats(point(0, 0), point(20, 2), point(40, 4), point(80, 8))),
	}, nil)
	indexReader, err := index.NewFileReader(filepath.Join(left, "index"), index.DecodePostingsRaw)
	if err != nil {
		t.Fatal(err)
	}
	postings, err := indexReader.Postings(t.Context(), prom.NameLabel, "requests_bucket")
	if err != nil || !postings.Next() {
		t.Fatalf("fixture postings = %v, %v", err, postings.Err())
	}
	stones := tombstones.NewMemTombstones()
	stones.AddInterval(postings.At(), tombstones.Interval{Mint: 90, Maxt: 90})
	if _, err := tombstones.WriteFile(slog.Default(), left, stones); err != nil {
		t.Fatal(err)
	}
	if err := indexReader.Close(); err != nil {
		t.Fatal(err)
	}

	fh := chunkenc.NewFloatHistogramChunk()
	app, err := fh.Appender()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := app.AppendFloatHistogram(nil, 0, 100, &histogram.FloatHistogram{Count: 1, ZeroCount: 1}, false); err != nil {
		t.Fatal(err)
	}
	writeSourceBlockIn(t, bucket, ulid.ULID{15: 2}, blockBounds{70, 190}, []testSeries{
		series("a", "1", floats(point(80, 15), point(100, 1), pointBits{110, value.StaleNaN}, point(120, 4), point(140, 10))),
		series("c", "2", floats(point(90, 0), point(100, 1), point(125, 3), point(160, 5))),
		series("hist", "3", chunks.Meta{MinTime: 100, MaxTime: 100, Chunk: fh}),
	}, nil)
	writeSourceBlockIn(t, bucket, ulid.ULID{15: 3}, blockBounds{130, 210}, []testSeries{
		series("a", "1", floats(point(140, 11), point(170, 15), point(200, 19))),
		series("c", "2", floats(point(160, 5), point(190, 8))),
	}, nil)
	history, err := OpenHistoryReader(t.Context(), map[string]string{testTenant: bucket})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = history.Close() })

	req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 200,
		Mode: publicprom.SelectWindow, EvalStart: 50, EvalEnd: 200, Step: 25, Range: 50,
		Aggregate: publicprom.AggregateRequest{Op: publicprom.AggregateSum, Grouping: []string{"le"}, Start: 50, End: 200, Step: 25},
		Matchers: []prom.Matcher{
			{Name: prom.NameLabel, Value: "requests_bucket", Type: "="},
			{Name: "__ignore_usage__", Type: "="},
			{Name: "id", Value: "hist", Type: "!="},
		},
	}
	limits := prom.QueryLimits{MaxFetchedChunks: 100}
	verify := func(t *testing.T, req prom.SelectRequest, wantPush bool) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		rawReq := req
		rawReq.Mode = 0
		raw, err := history.SelectWithLimits(ctx, rawReq, limits)
		if err != nil {
			t.Fatal(err)
		}
		want, wantResult, err := publicprom.EvaluateSelectRangeInProcess(ctx, req, raw)
		if err != nil || (wantResult != nil) != wantPush {
			t.Fatalf("batch result = %+v, %v, want push %t", wantResult, err, wantPush)
		}
		if wantResult == nil {
			want = raw
		}
		got, result, encoded, err := history.SelectGroupedRangeInProcess(ctx, req, limits, true)
		if err != nil || !reflect.DeepEqual(wantResult, result) {
			t.Fatalf("stream metadata = %+v, %v, want %+v", result, err, wantResult)
		}
		if encoded != !wantPush {
			t.Fatalf("encoded fallback = %t, want %t", encoded, !wantPush)
		}
		if encoded {
			if len(got) != len(want) {
				t.Fatalf("encoded fallback returned %d rows, want %d", len(got), len(want))
			}
			for i, row := range got {
				if !labels.Equal(row.Labels, want[i].Labels) || row.Encoded == nil || row.Samples != nil {
					t.Fatalf("unexpected encoded fallback row %d: %+v", i, row)
				}
				checkEncodedHistoryIterator(t, row.Encoded.Iterator(nil), want[i].Samples)
			}
			return
		}
		var expected, observed bytes.Buffer
		if err := prom.WriteSelectResponse(ctx, &expected, want); err != nil {
			t.Fatal(err)
		}
		if err := prom.WriteSelectResponse(ctx, &observed, got); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(observed.Bytes(), expected.Bytes()) {
			t.Fatalf("stream rows = %+v, want %+v", got, want)
		}
	}
	for _, fn := range []string{"rate", "increase"} {
		t.Run(fn, func(t *testing.T) {
			req := req
			req.Func = fn
			verify(t, req, true)
		})
	}
	t.Run("float histogram decline", func(t *testing.T) {
		req := req
		req.Func = "rate"
		req.Matchers = req.Matchers[:2]
		verify(t, req, false)
	})
	t.Run("cancel during merge", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		err := history.visitSelectBlocks(ctx, req, func(plan selectPlan, blocks []*mimirblocks.Block) error {
			var seen int
			err := streamHistoryRows(ctx, blocks, plan, limits, func(row prom.SelectSeries, err error) bool {
				seen++
				if row.Labels.Get("id") != "a" || err != nil {
					t.Fatalf("first merged row = %+v, %v", row, err)
				}
				cancel()
				return true
			})
			if seen != 1 {
				t.Fatalf("visited %d rows, want 1", seen)
			}
			return err
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("stream error = %v, want cancellation", err)
		}
	})
	t.Run("source chunk limit", func(t *testing.T) {
		req := req
		req.Func = "rate"
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, result, _, err := history.SelectGroupedRangeInProcess(ctx, req, prom.QueryLimits{MaxFetchedChunks: 1}, true)
		var limit *prom.QueryLimitError
		if result != nil || !errors.As(err, &limit) || limit.Reason != prom.FetchedChunksLimit {
			t.Fatalf("result = %+v, error = %v, want fetched-chunks limit", result, err)
		}
	})
}
