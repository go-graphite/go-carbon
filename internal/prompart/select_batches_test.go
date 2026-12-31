package prompart

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"runtime"
	"testing"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

func TestLocalSelectBatchesMatchSerial(t *testing.T) {
	previous := runtime.GOMAXPROCS(4)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })

	const publishedRows, samplesPerRow = 1550, 20
	series := make([]testSeries, 0, publishedRows)
	values := []float64{1e20, 1, -1e20, math.Copysign(0, -1)}
	for i := range publishedRows {
		value := math.Float64bits(values[i%len(values)])
		if i%13 == 0 {
			value = 0x7ff8000000000032
		}
		points := make([]pointBits, samplesPerRow)
		for j := range points {
			points[j] = pointBits{int64(j * 5), value}
		}
		series = append(series, testSeries{
			labels: []promwire.Label{{Name: promwire.NameLabel, Value: "metric"}, {Name: "row", Value: fmt.Sprintf("%04d", i)}},
			chunks: []chunks.Meta{floatChunk(t, chunkenc.NewXORChunk(), points...)},
		})
	}
	root := t.TempDir()
	if _, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: writeSourceBlock(t, blockBounds{0, 110}, series, nil),
		Root:   root, Tenant: testTenant, BatchSeries: 1300, PartBytes: DefaultPartBytes,
	}); err != nil {
		t.Fatal(err)
	}
	reader := openTestReader(t, root, ReaderOptions{BlocksCacheBytes: 1 << 20})
	req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 100,
		Matchers: []prom.Matcher{{Name: promwire.NameLabel, Value: "metric", Type: "="}}}

	wire := func(t *testing.T, rows []prom.SelectSeries) []byte {
		t.Helper()
		var result bytes.Buffer
		if err := promwire.WriteSelectResponse(t.Context(), &result, rows); err != nil {
			t.Fatal(err)
		}
		return result.Bytes()
	}
	read := func(t *testing.T, lanes int, limits promwire.QueryLimits, byteCap int64) ([]prom.SelectSeries, int64, error) {
		t.Helper()
		reader.workers.max = lanes
		rows, n, err := reader.SelectWithChunkBytes(t.Context(), req, limits, byteCap)
		if extra := reader.workers.extra.Load(); extra != 0 {
			t.Fatalf("Select returned with %d spare lanes still reserved", extra)
		}
		return rows, n, err
	}
	check := func(t *testing.T, limits promwire.QueryLimits, byteCap int64, reason string) {
		t.Helper()
		want, wantCount, wantErr := read(t, 1, limits, byteCap)
		got, gotCount, gotErr := read(t, 4, limits, byteCap)
		if fmt.Sprint(wantErr) != fmt.Sprint(gotErr) || gotCount != wantCount {
			t.Fatalf("serial bytes/error %d/%v, parallel %d/%v", wantCount, wantErr, gotCount, gotErr)
		}
		if reason != "" {
			var limit *promwire.QueryLimitError
			if got != nil || !errors.As(gotErr, &limit) || limit.Reason != reason {
				t.Fatalf("parallel error %v, want limit %q", gotErr, reason)
			}
			return
		}
		if gotErr != nil || len(got) != publishedRows || !bytes.Equal(wire(t, want), wire(t, got)) {
			t.Fatalf("parallel selected %d rows: %v; expected %d byte-identical rows", len(got), gotErr, publishedRows)
		}
	}

	t.Run("accepted", func(t *testing.T) {
		check(t, promwire.QueryLimits{MaxFetchedSeries: publishedRows, MaxFetchedChunks: publishedRows, MaxSamples: samplesPerRow * publishedRows}, 1<<24, "")
	})
	t.Run("mid-batch", func(t *testing.T) {
		n := int64(selectBatchRows + 17)
		check(t, promwire.QueryLimits{MaxFetchedSeries: n, MaxFetchedChunks: n, MaxSamples: samplesPerRow * n}, 0, promwire.FetchedSeriesLimit)
		check(t, promwire.QueryLimits{MaxFetchedChunks: n, MaxSamples: samplesPerRow * n}, 0, promwire.FetchedChunksLimit)
		check(t, promwire.QueryLimits{MaxSamples: samplesPerRow*n + 1}, 0, promwire.FetchedSamplesLimit)
		_, total, err := read(t, 1, promwire.QueryLimits{}, 1<<24)
		if err != nil || total <= 1 {
			t.Fatalf("measure original chunk bytes: %d, %v", total, err)
		}
		check(t, promwire.QueryLimits{}, total/2, promwire.FetchedChunkBytesLimit)
	})
	t.Run("pushdown", func(t *testing.T) {
		query := req
		query.Aggregate = prom.AggregateRequest{Op: prom.AggregateSum, Start: 50, End: 100, Step: 50, Lookback: 51}
		reader.workers.max = 1
		want, wantCount, err := reader.SelectAggregateInProcess(t.Context(), query)
		if err != nil {
			t.Fatal(err)
		}
		reader.workers.max = 4
		got, gotCount, err := reader.SelectAggregateInProcess(t.Context(), query)
		if err != nil || len(got) == 0 || !reflect.DeepEqual(gotCount, wantCount) || !bytes.Equal(wire(t, want), wire(t, got)) {
			t.Fatalf("parallel aggregate counts %v, expected %v: %v", gotCount, wantCount, err)
		}

		query.Mode, query.Func = prom.SelectWindow, "max_over_time"
		query.EvalStart, query.EvalEnd, query.Step, query.Range = 50, 100, 50, 30
		reader.workers.max = 1
		want, wantRange, handled, err := reader.SelectGroupedRangeInProcess(t.Context(), query)
		if err != nil || !handled {
			t.Fatalf("serial range handled=%t: %v", handled, err)
		}
		reader.workers.max = 4
		got, gotRange, handled, err := reader.SelectGroupedRangeInProcess(t.Context(), query)
		if err != nil || !handled || gotRange == nil || !reflect.DeepEqual(gotRange, wantRange) || !bytes.Equal(wire(t, want), wire(t, got)) {
			t.Fatalf("parallel range handled=%t: %v", handled, err)
		}
	})
	t.Run("cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		blocks, plan, err := reader.pinSelect(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		defer reader.mu.RUnlock()
		plan.visitSamples = func(labels.Labels, []sample) bool {
			if extra := reader.workers.extra.Load(); extra != 3 {
				t.Errorf("parallel visitor ran with %d spare lanes, want 3", extra)
			}
			cancel()
			return true
		}
		reader.workers.max = 4
		if _, err := reader.selectBlock(ctx, &blocks[0], plan, &queryAccounting{}); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled Select returned %v", err)
		}
		if extra := reader.workers.extra.Load(); extra != 0 {
			t.Fatalf("canceled Select left %d lanes reserved", extra)
		}
	})
	t.Run("late part error", func(t *testing.T) {
		// Avoid masking the injected read failure with a verified frame
		// from an earlier query. Restore the original snapshot at teardown.
		part := &reader.blocks[0].parts[1]
		oldFile, oldCache := part.data, reader.caches
		empty, err := os.CreateTemp(t.TempDir(), "empty")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			part.data, reader.caches = oldFile, oldCache
			if err := empty.Close(); err != nil {
				t.Error(err)
			}
		})
		part.data, reader.caches = empty, nil
		_, _, wantErr := read(t, 1, promwire.QueryLimits{}, 0)
		_, _, gotErr := read(t, 4, promwire.QueryLimits{}, 0)
		if wantErr == nil || fmt.Sprint(gotErr) != fmt.Sprint(wantErr) {
			t.Fatalf("serial error %v, parallel error %v", wantErr, gotErr)
		}
		check(t, promwire.QueryLimits{MaxSamples: samplesPerRow * (selectBatchRows + 1)}, 0, promwire.FetchedSamplesLimit)
	})
}
