package carbonserver

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"testing"
	"time"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/prom"
)

func TestPromHistoryStreamWireParity(t *testing.T) {
	block, _, _ := newSelectFixtureBlock(t)
	root := filepath.Dir(block)
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{selectFixtureTenant: root})
	selectMust(t, err)
	listener := NewCarbonserverListener(nil)
	listener.SetPromHistory(history)
	t.Cleanup(func() { selectMust(t, listener.Stop()) })
	stream := listener.newHTTPMux()
	legacy := http.NewServeMux()
	listener.registerPromSelect(legacy, func(string) promReadSource { return materializedHistory{history} })

	for _, tc := range []struct {
		name       string
		metric     string
		labels     bool
		windows    bool
		histograms bool
		deadline   bool
		limits     promwire.QueryLimits
		code       int
	}{
		{name: "empty", metric: "absent", code: http.StatusOK},
		{name: "floats", metric: "demo_scalar", code: http.StatusOK},
		{name: "histograms", histograms: true, code: http.StatusOK},
		{name: "unsupported histogram", code: http.StatusUnprocessableEntity},
		{name: "source error precedes unsupported histogram", limits: promwire.QueryLimits{MaxFetchedSeries: 1}, code: http.StatusBadRequest},
		{name: "read windows", metric: "demo_scalar", windows: true, code: http.StatusOK},
		{name: "labels only", labels: true, limits: promwire.QueryLimits{MaxSamples: 1}, code: http.StatusOK},
		{name: "deadline", deadline: true, code: http.StatusGatewayTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			if tc.deadline {
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadline(ctx, time.Time{})
				defer cancel()
			}
			req := prom.SelectRequest{Tenant: selectFixtureTenant, Start: 1, End: 100, LabelsOnly: tc.labels}
			if tc.metric != "" {
				req.Matchers = []prom.Matcher{{Name: "__name__", Value: tc.metric, Type: "="}}
			}
			if tc.windows {
				req.Mode, req.Step, req.Lookback = prom.SelectLatest, 25, 6
				req.EvalStart, req.EvalEnd = 10, 86
			}
			policy, err := promwire.LoadQueryLimitPolicy(tc.limits, "")
			selectMust(t, err)
			listener.SetPromQueryLimits(policy)
			headers := http.Header{}
			if tc.histograms {
				headers.Set(prom.SelectHistogramsHeader, "1")
			}
			want, got := httptest.NewRecorder(), httptest.NewRecorder()
			legacy.ServeHTTP(want, windowSelectRequest(ctx, req, headers))
			stream.ServeHTTP(got, windowSelectRequest(ctx, req, headers))
			size := got.Header().Get(promSelectDecodedBytesHeader)
			var wantSize string
			if tc.code == http.StatusOK {
				wantSize = strconv.Itoa(got.Body.Len())
			}
			if size != wantSize {
				t.Fatalf("prepared size %q, want %q", size, wantSize)
			}
			got.Header().Del(promSelectDecodedBytesHeader)
			if got.Code != tc.code || got.Code != want.Code ||
				!bytes.Equal(got.Body.Bytes(), want.Body.Bytes()) || !reflect.DeepEqual(got.Header(), want.Header()) {
				t.Fatalf("Select differs: got %d %v %x, want %d %v %x",
					got.Code, got.Header(), got.Body.Bytes(), want.Code, want.Header(), want.Body.Bytes())
			}
			if tc.histograms {
				headers.Set(prom.SelectChunksHeader, prom.SelectXORSourceSeriesMode)
				headers.Set(prom.SelectMetadataHeader, "chunks")
				fallback := httptest.NewRecorder()
				stream.ServeHTTP(fallback, windowSelectRequest(ctx, req, headers))
				if fallback.Code != want.Code || !bytes.Equal(fallback.Body.Bytes(), want.Body.Bytes()) ||
					fallback.Header().Get(prom.SelectChunksHeader) != "" ||
					fallback.Header().Get(promSelectDecodedBytesHeader) != strconv.Itoa(fallback.Body.Len()) {
					t.Fatalf("XOR histogram fallback differs: %d %v %x", fallback.Code, fallback.Header(), fallback.Body.Bytes())
				}
			}
		})
	}
}

func TestPromHistoryStreamBorrowedRows(t *testing.T) {
	root := t.TempDir()
	writeSelectMemoryBlock(t, root, "00000000000000000000000003", 64, 0)
	writeSelectMemoryBlock(t, root, "00000000000000000000000004", 64, 1)
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{selectFixtureTenant: root})
	selectMust(t, err)
	t.Cleanup(func() { selectMust(t, history.Close()) })
	for _, req := range []prom.SelectRequest{
		{Start: 1, End: 100, KeepSourceSeries: true},
		{Start: 77, End: 100, KeepSourceSeries: true, Mode: prom.SelectLatest, Step: 5, Lookback: 1, EvalStart: 79, EvalEnd: 100},
		{Start: 80, End: 100, KeepSourceSeries: true, Mode: prom.SelectLatest, Step: 5, Lookback: 1, EvalStart: 83, EvalEnd: 100},
		{Start: 1, End: 100, LabelsOnly: true},
	} {
		req.Tenant = selectFixtureTenant
		packed, err := history.SelectPackedWithLimits(t.Context(), req, promwire.QueryLimits{})
		selectMust(t, err)
		if len(packed) == 0 {
			t.Fatalf("empty materialized fixture for %+v", req)
		}
		var want, got bytes.Buffer
		selectMust(t, promwire.WriteSelectResponse(t.Context(), &want, packed))
		spool, _, _, err := spoolHistorySelect(t.Context(), history, req, promwire.QueryLimits{}, 0, false, "", 0)
		selectMust(t, err)
		selectMust(t, spool.writeResponse(t.Context(), &got, nil))
		spool.close()
		if !bytes.Equal(want.Bytes(), got.Bytes()) {
			t.Fatalf("packed and streamed differ: %d vs %d bytes for %+v", want.Len(), got.Len(), req)
		}
	}
}

func TestPromHistoryStreamLateFrameAndCancellation(t *testing.T) {
	root := t.TempDir()
	writeHistoryChunkLimitBlock(t, root, selectBatchRows+2, 1)
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{selectFixtureTenant: root})
	selectMust(t, err)
	t.Cleanup(func() { selectMust(t, history.Close()) })
	req := prom.SelectRequest{Tenant: selectFixtureTenant, Start: 1, End: 10}

	for _, limit := range []int64{0, selectBatchRows + 1} {
		count := 0
		_, err := history.VisitSelectRows(t.Context(), req, promwire.QueryLimits{MaxFetchedSeries: limit}, 0, func(prom.SelectSeries) error {
			count++
			if count == selectBatchRows+1 {
				return promwire.ErrSelectFrameSize
			}
			return nil
		})
		var refused *prom.LimitError
		if count != selectBatchRows+1 || (limit == 0 && !errors.Is(err, promwire.ErrSelectFrameSize)) ||
			(limit != 0 && !errors.As(err, &refused)) {
			t.Fatalf("after %d rows with limit %d: %v", count, limit, err)
		}
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	count := 0
	_, err = history.VisitSelectRows(ctx, req, promwire.QueryLimits{}, 0, func(prom.SelectSeries) error {
		count++
		if count == selectBatchRows {
			cancel()
		}
		return nil
	})
	if count != selectBatchRows || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel after %d rows: %v", count, err)
	}
}

func TestPromHistoryStreamLiveHeap(t *testing.T) {
	if testing.Short() {
		t.Skip("checks the live heap of a large result")
	}
	const rows, samples = 4096, 512
	root := t.TempDir()
	writeHistoryChunkLimitBlock(t, root, rows, samples)
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{selectFixtureTenant: root})
	selectMust(t, err)
	t.Cleanup(func() { selectMust(t, history.Close()) })
	spool := &selectSpool{batch: make([]byte, 0, selectBatchBytes)}
	defer spool.close()
	var encoder promwire.SelectFrameEncoder
	var mem runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&mem)
	baseline, peak := mem.HeapAlloc, mem.HeapAlloc
	count := 0
	req := prom.SelectRequest{Tenant: selectFixtureTenant, Start: 1, End: samples}
	_, err = history.VisitSelectRows(t.Context(), req, promwire.QueryLimits{}, 0, func(row prom.SelectSeries) error {
		if len(row.Samples) != samples {
			t.Fatalf("row %d: got %d samples", count, len(row.Samples))
		}
		if err := finishSelectSpoolRow(encoder.Write(t.Context(), spool, row), spool); err != nil {
			return err
		}
		count++
		if count == rows/2 || count == rows {
			runtime.GC()
			runtime.ReadMemStats(&mem)
			peak = max(peak, mem.HeapAlloc)
		}
		return nil
	})
	selectMust(t, err)
	if count != rows || spool.file == nil {
		t.Fatalf("expected a spilled %d-row result, got %d rows", rows, count)
	}
	if peak > baseline+(8<<20) {
		t.Fatalf("live heap grew %d bytes during a %d-byte decoded result", peak-baseline, rows*samples*32)
	}
}

func TestPromHistoryStreamSpoolUnavailable(t *testing.T) {
	block, _, _ := newSelectFixtureBlock(t)
	root := filepath.Dir(block)
	writeSelectMemoryBlock(t, root, "00000000000000000000000003", 128, 0)
	writeSelectMemoryBlock(t, root, "00000000000000000000000004", 128, 1)
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{selectFixtureTenant: root})
	selectMust(t, err)
	listener := NewCarbonserverListener(nil)
	listener.SetPromHistory(history)
	t.Cleanup(func() { selectMust(t, listener.Stop()) })
	mux := listener.newHTTPMux()
	fetch := func() *httptest.ResponseRecorder {
		out := httptest.NewRecorder()
		mux.ServeHTTP(out, selectFixtureRequest(t.Context(), "budget_metric"))
		return out
	}
	want := fetch()
	if want.Code != http.StatusOK || want.Body.Len() <= selectBatchBytes ||
		want.Header().Get(promSelectDecodedBytesHeader) != strconv.Itoa(want.Body.Len()) {
		t.Fatalf("fixture did not exceed the batch: status %d, bytes %d", want.Code, want.Body.Len())
	}

	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "missing"))
	got := fetch()
	if got.Code != want.Code || !bytes.Equal(got.Body.Bytes(), want.Body.Bytes()) ||
		got.Header().Get(promSelectDecodedBytesHeader) != "" {
		t.Fatalf("spool failure: status %d/%d, bytes %d/%d", got.Code, want.Code, got.Body.Len(), want.Body.Len())
	}
}

// Prometheus history Select spills staged rows at 128 rows or 64 KiB.
func TestPerfSelectSpoolRowAndByteBatches(t *testing.T) {
	const batchRows, batchBytes = 128, 64 << 10
	if selectBatchRows != batchRows || selectBatchBytes != batchBytes {
		t.Fatalf("Select spool allows %d rows and %d bytes, want %d rows and %d bytes", selectBatchRows, selectBatchBytes, batchRows, batchBytes)
	}
	for _, size := range []int{1, batchBytes + 1} {
		var expected bytes.Buffer
		spool := &selectSpool{batch: make([]byte, 0, selectBatchBytes)}
		t.Cleanup(spool.close)
		count := 1
		if size == 1 {
			count = batchRows
		}
		for i := range count {
			frame := bytes.Repeat([]byte{byte(i)}, size)
			if size == 1 && spool.file != nil {
				t.Fatalf("spilled before the row bound at row %d", i)
			}
			_, err := spool.Write(frame)
			selectMust(t, finishSelectSpoolRow(err, spool))
			_, _ = expected.Write(frame)
		}
		if spool.file == nil || len(spool.batch) != 0 {
			t.Fatal("expected a disk spill at the batch boundary")
		}
		_, err := spool.file.Seek(0, io.SeekStart)
		selectMust(t, err)
		got, err := io.ReadAll(spool.file)
		selectMust(t, err)
		if !bytes.Equal(got, expected.Bytes()) {
			t.Fatal("spill changed the frame bytes")
		}
		if _, err := os.Stat(spool.file.Name()); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("spool still has a directory entry: %v", err)
		}
	}
}
