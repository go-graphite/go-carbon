package carbonserver

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/NYTimes/gziphandler"
	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/klauspost/compress/zstd"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
)

// spec: Prepared Select advertises the exact decoded wire byte count for all 3 encodings: identity, gzip and zstd.
func TestPerfSelectPreparedDecodedBytes(t *testing.T) {
	block, _, _ := newSelectFixtureBlock(t)
	bucket := filepath.Dir(block)
	writeSelectMemoryBlock(t, bucket, "00000000000000000000000003", 64, 0)
	writeSelectMemoryBlock(t, bucket, "00000000000000000000000004", 64, 1)
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{selectFixtureTenant: bucket})
	selectMust(t, err)
	listener := NewCarbonserverListener(nil)
	listener.SetPromHistory(history)
	t.Cleanup(func() { selectMust(t, listener.Stop()) })
	mux := gziphandler.GzipHandler(listener.newHTTPMux())
	legacyMux := http.NewServeMux()
	listener.registerPromSelect(legacyMux, func(string) promReadSource { return materializedHistory{history} })
	legacy := gziphandler.GzipHandler(legacyMux)
	req := prom.SelectRequest{Tenant: selectFixtureTenant, Start: 1, End: 100}

	for _, tc := range []struct {
		name      string
		budget    int64
		limits    promwire.QueryLimits
		chunkMode string
		aggregate string
		chunkCap  string
		compress  string
		wantCode  int
		streamed  uint64
	}{
		{name: "shared", budget: 8 << 20, wantCode: http.StatusOK, streamed: 1},
		{name: "bounded", budget: 192 << 10, wantCode: http.StatusOK, streamed: 1},
		{name: "plain XOR", budget: 192 << 10, chunkMode: "xor", wantCode: http.StatusOK, streamed: 1},
		{name: "declined aggregate offer", budget: 192 << 10, aggregate: prom.SelectAggregateMode, wantCode: http.StatusOK, streamed: 1},
		{name: "declined range offer", budget: 192 << 10, aggregate: prom.SelectRangePushdownMode, wantCode: http.StatusOK, streamed: 1},
		{name: "bounded with original chunk byte count", budget: 192 << 10, chunkCap: "10000000", wantCode: http.StatusOK, streamed: 1},
		{name: "source chunks", budget: 8 << 20, chunkMode: prom.SelectSourceChunksMode, wantCode: http.StatusOK, streamed: 1},
		{name: "bounded source chunks", budget: 132 << 10, chunkMode: prom.SelectSourceChunksMode, chunkCap: "10000000", wantCode: http.StatusOK, streamed: 1},
		{name: "zstd", budget: 8 << 20, compress: "zstd", wantCode: http.StatusOK, streamed: 1},
		{name: "bounded zstd", budget: (4 << 20) + (192 << 10), compress: "zstd", wantCode: http.StatusOK, streamed: 1},
		{name: "bounded gzip", budget: (1 << 20) + (192 << 10), compress: "gzip", wantCode: http.StatusOK, streamed: 1},
		{name: "late sample limit", budget: 192 << 10, limits: promwire.QueryLimits{MaxSamples: 7000}, wantCode: http.StatusBadRequest},
		{name: "late chunk limit", budget: 192 << 10, limits: promwire.QueryLimits{MaxFetchedChunks: 100}, wantCode: http.StatusBadRequest},
		{name: "series limit", budget: 192 << 10, limits: promwire.QueryLimits{MaxFetchedSeries: 4}, wantCode: http.StatusBadRequest},
		{name: "chunk byte limit", budget: 192 << 10, chunkCap: "2048", wantCode: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy, err := promwire.LoadQueryLimitPolicy(tc.limits, "")
			selectMust(t, err)
			listener.SetPromQueryLimits(policy)
			h := http.Header{}
			h.Set(prom.SelectHistogramsHeader, "1")
			if tc.chunkMode != "" {
				h.Set(prom.SelectChunksHeader, tc.chunkMode)
			}
			if tc.aggregate != "" {
				h.Set(prom.SelectAggregateHeader, tc.aggregate)
			}
			if tc.chunkCap != "" {
				h.Set(prom.SelectChunkBytesHeader, tc.chunkCap)
			}
			if tc.compress != "" {
				h.Set("Accept-Encoding", tc.compress)
			}
			fetch := func(handler http.Handler, b *selectmem.Budget) *httptest.ResponseRecorder {
				listener.SetPromSelectMemoryBudget(b)
				out := httptest.NewRecorder()
				handler.ServeHTTP(out, windowSelectRequest(t.Context(), req, h))
				return out
			}
			want := fetch(legacy, nil)
			budget := selectmem.New(tc.budget)
			got := fetch(mux, budget)
			if tc.streamed != 0 {
				want.Header().Set(promSelectDecodedBytesHeader, strconv.FormatInt(decodedSelectFixtureSize(t, want), 10))
			}
			if want.Code != tc.wantCode || got.Code != want.Code || !bytes.Equal(got.Body.Bytes(), want.Body.Bytes()) ||
				!reflect.DeepEqual(got.Header(), want.Header()) {
				t.Fatalf("Select differs: codes %d/%d, headers %v/%v, body lengths %d/%d",
					got.Code, want.Code, got.Header(), want.Header(), got.Body.Len(), want.Body.Len())
			}
			if tc.compress != "" && got.Header().Get("Content-Encoding") != tc.compress {
				t.Fatalf("Content-Encoding = %q, want %q", got.Header().Get("Content-Encoding"), tc.compress)
			}
			if s := budget.Stats(); s.Reserved != 0 || s.Waiting != 0 || s.Peak == 0 ||
				s.Peak > s.Limit || s.Streamed != tc.streamed || s.Exclusive != 0 {
				t.Fatalf("budget outcome: %+v", s)
			}
		})
	}

	t.Run("oversized working set succeeds", func(t *testing.T) {
		listener.SetPromSelectMemoryBudget(nil)
		headers := http.Header{}
		headers.Set(prom.SelectHistogramsHeader, "1")
		want := httptest.NewRecorder()
		legacy.ServeHTTP(want, windowSelectRequest(t.Context(), req, headers))
		budget := selectmem.New(1)
		listener.SetPromSelectMemoryBudget(budget)
		out := httptest.NewRecorder()
		mux.ServeHTTP(out, windowSelectRequest(t.Context(), req, headers))
		want.Header().Set(promSelectDecodedBytesHeader, strconv.Itoa(want.Body.Len()))
		if want.Code != http.StatusOK || out.Code != want.Code || !bytes.Equal(out.Body.Bytes(), want.Body.Bytes()) ||
			!reflect.DeepEqual(out.Header(), want.Header()) {
			t.Fatalf("oversized Select differs: codes %d/%d, headers %v/%v, body lengths %d/%d",
				out.Code, want.Code, out.Header(), want.Header(), out.Body.Len(), want.Body.Len())
		}
		if s := budget.Stats(); s.Reserved+s.Overflow != 0 || s.Waiting != 0 || s.Oversized != 1 || s.Exclusive != 1 {
			t.Fatalf("oversized budget outcome: %+v", s)
		}
	})
}

func decodedSelectFixtureSize(t *testing.T, response *httptest.ResponseRecorder) int64 {
	t.Helper()
	raw := bytes.NewReader(response.Body.Bytes())
	var decoded io.Reader
	switch response.Header().Get("Content-Encoding") {
	case "gzip":
		reader, err := gzip.NewReader(raw)
		selectMust(t, err)
		defer reader.Close()
		decoded = reader
	case "zstd":
		reader, err := zstd.NewReader(raw)
		selectMust(t, err)
		defer reader.Close()
		decoded = reader
	default:
		return int64(raw.Len())
	}
	n, err := io.Copy(io.Discard, decoded)
	selectMust(t, err)
	return n
}

// Hide the concrete history type to exercise the materializing HTTP path.
type materializedHistory struct{ *prompart.HistoryReader }

func writeSelectMemoryBlock(t *testing.T, bucket, id string, seriesCount int, offset float64) {
	t.Helper()
	root := filepath.Join(bucket, id)
	selectMust(t, os.Mkdir(root, 0700))
	meta := fmt.Sprintf(`{"ulid":%q,"version":1,"minTime":1,"maxTime":101}`, id)
	selectMust(t, os.WriteFile(filepath.Join(root, "meta.json"), []byte(meta), 0600))
	cw, err := chunks.NewWriter(filepath.Join(root, "chunks"))
	selectMust(t, err)
	iw, err := index.NewWriter(t.Context(), filepath.Join(root, "index"))
	selectMust(t, err)
	const metric = "budget_metric"
	for _, symbol := range []string{"__name__", metric, "fixture_id"} {
		selectMust(t, iw.AddSymbol(symbol))
	}
	for i := range seriesCount {
		selectMust(t, iw.AddSymbol(fmt.Sprintf("series-%03d", i)))
	}
	for i := range seriesCount {
		c := chunkenc.NewXORChunk()
		app, err := c.Appender()
		selectMust(t, err)
		for ts := int64(1); ts <= 80; ts++ {
			bits := uint64(ts+1) * 11400714819323198485
			bits ^= uint64(i+1) * 14029467366897019727
			v := math.Float64frombits(bits&0x000fffffffffffff|0x3ff0000000000000) + offset
			switch ts {
			case 3:
				v = math.Copysign(0, -1)
			case 5:
				v = math.Float64frombits(value.StaleNaN)
			case 7:
				v = math.Float64frombits(0x7ff800000000003a + uint64(offset))
			}
			app.Append(0, ts, v)
		}
		m := []chunks.Meta{{Chunk: c, MinTime: 1, MaxTime: 80}}
		selectMust(t, cw.WriteChunks(m...))
		ls := labels.FromStrings("__name__", metric, "fixture_id", fmt.Sprintf("series-%03d", i))
		selectMust(t, iw.AddSeries(storage.SeriesRef(i+1), ls, m...))
	}
	selectMust(t, iw.Close())
	selectMust(t, cw.Close())
}

// spec: A stalled Prometheus history Select keeps its staged response charged against the shared budget until the write finishes, and competing requests cannot overcommit the budget.
func TestPerfPromSelectMemoryHoldsBudgetThroughWrite(t *testing.T) {
	block, _, _ := newSelectFixtureBlock(t)
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{selectFixtureTenant: filepath.Dir(block)})
	selectMust(t, err)
	listener := NewCarbonserverListener(nil)
	listener.SetPromHistory(history)
	t.Cleanup(func() { selectMust(t, listener.Stop()) })
	budget := selectmem.New(96 << 10)
	listener.SetPromSelectMemoryBudget(budget)
	listener.SetRequestTimeout(time.Second)
	mux := listener.newHTTPMux()
	req := prom.SelectRequest{Tenant: selectFixtureTenant, Start: 1, End: 100,
		Matchers: []prom.Matcher{{Name: "__name__", Value: "demo_scalar", Type: "="}}}

	synctest.Test(t, func(t *testing.T) {
		writer := &selectStalledWriter{
			ResponseRecorder: httptest.NewRecorder(),
			writing:          make(chan struct{}),
			resume:           make(chan struct{}),
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			mux.ServeHTTP(writer, windowSelectRequest(t.Context(), req, nil))
		}()
		<-writer.writing
		ctx, cancel := context.WithCancel(t.Context())
		canceled := httptest.NewRecorder()
		cancelDone := make(chan struct{})
		go func() {
			defer close(cancelDone)
			mux.ServeHTTP(canceled, windowSelectRequest(ctx, req, nil))
		}()
		synctest.Wait()
		stalled := budget.Stats()
		if stalled.Peak > stalled.Limit || stalled.Overflow != 0 || stalled.Waiting == 0 || stalled.Reserved+stalled.Waiting <= stalled.Limit {
			t.Errorf("while first write is stalled: %+v", stalled)
		}
		cancel()
		<-cancelDone
		if canceled.Body.Len() != 0 {
			t.Errorf("canceled waiter wrote a body: %q", canceled.Body)
		}

		timedOut := httptest.NewRecorder()
		mux.ServeHTTP(timedOut, windowSelectRequest(t.Context(), req, nil))
		if timedOut.Code != http.StatusGatewayTimeout || !bytes.Contains(timedOut.Body.Bytes(), []byte("query_timeout")) {
			t.Errorf("queued deadline: %d %q", timedOut.Code, timedOut.Body)
		}
		close(writer.resume)
		<-done
		if sent := writer.Body.Len(); sent == 0 || stalled.Reserved < int64(sent) {
			t.Errorf("stalled Select sent %d bytes after holding %d reserved bytes", sent, stalled.Reserved)
		}
		if s := budget.Stats(); s.Reserved != 0 || s.Waiting != 0 {
			t.Fatalf("reservation leak: %+v", s)
		}
	})
}

// spec: Eight concurrent Prometheus history Selects reach response writes without exclusive admission under a 2 MiB shared memory budget.
func TestPerfConcurrentPromSelectsReachWritesWithinBudget(t *testing.T) {
	const clients = 8
	root := t.TempDir()
	writeSelectMemoryBlock(t, root, "00000000000000000000000003", 192, 0)
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{selectFixtureTenant: root})
	selectMust(t, err)
	listener := NewCarbonserverListener(nil)
	listener.SetPromHistory(history)
	t.Cleanup(func() { selectMust(t, listener.Stop()) })
	mux := listener.newHTTPMux()
	req := prom.SelectRequest{Tenant: selectFixtureTenant, Start: 1, End: 100}
	headers := http.Header{}
	headers.Set(prom.SelectChunksHeader, "xor")
	want := httptest.NewRecorder()
	mux.ServeHTTP(want, windowSelectRequest(t.Context(), req, headers))
	if want.Code != http.StatusOK || want.Body.Len() <= selectBatchBytes ||
		!bytes.HasPrefix(want.Body.Bytes(), []byte{8, promwire.SelectXORVersion}) {
		t.Fatalf("expected a spilling XOR response, got HTTP %d and %d bytes", want.Code, want.Body.Len())
	}

	budget := selectmem.New(2 << 20)
	listener.SetPromSelectMemoryBudget(budget)
	synctest.Test(t, func(t *testing.T) {
		var wg sync.WaitGroup
		var writers [clients]*selectStalledWriter
		resume := make(chan struct{})
		for i := range writers {
			writer := &selectStalledWriter{
				ResponseRecorder: httptest.NewRecorder(),
				writing:          make(chan struct{}),
				resume:           resume,
			}
			writers[i] = writer
			wg.Go(func() {
				mux.ServeHTTP(writer, windowSelectRequest(t.Context(), req, headers))
			})
		}
		synctest.Wait()
		for i, writer := range writers {
			select {
			case <-writer.writing:
			default:
				t.Errorf("request %d is still waiting for its first write", i)
			}
		}
		if s := budget.Stats(); s.Reserved != clients*selectCopyBytes || s.Waiting != 0 || s.Peak > s.Limit ||
			s.Exclusive != 0 || s.Streamed != clients {
			t.Errorf("while all writes are stalled: %+v", s)
		}
		close(resume)
		wg.Wait()
		for i, writer := range writers {
			if writer.Code != want.Code || !bytes.Equal(writer.Body.Bytes(), want.Body.Bytes()) {
				t.Errorf("request %d differs: HTTP %d, %d bytes", i, writer.Code, writer.Body.Len())
			}
		}
		if s := budget.Stats(); s.Reserved != 0 || s.Waiting != 0 || s.Peak > s.Limit {
			t.Errorf("after writes drained: %+v", s)
		}
	})
}

func TestConcurrentPromSelectsAroundOverflow(t *testing.T) {
	block, _, _ := newSelectFixtureBlock(t)
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{selectFixtureTenant: filepath.Dir(block)})
	selectMust(t, err)
	listener := NewCarbonserverListener(nil)
	listener.SetPromHistory(history)
	t.Cleanup(func() { selectMust(t, listener.Stop()) })
	mux := listener.newHTTPMux()
	req := prom.SelectRequest{Tenant: selectFixtureTenant, Start: 1, End: 100,
		Matchers: []prom.Matcher{{Name: "__name__", Value: "demo_scalar", Type: "="}}}
	compressed := http.Header{"Accept-Encoding": {"zstd"}}
	wantSmall, wantLarge := httptest.NewRecorder(), httptest.NewRecorder()
	mux.ServeHTTP(wantSmall, windowSelectRequest(t.Context(), req, nil))
	mux.ServeHTTP(wantLarge, windowSelectRequest(t.Context(), req, compressed))

	budget := selectmem.New(2 * selectBatchBytes)
	listener.SetPromSelectMemoryBudget(budget)
	synctest.Test(t, func(t *testing.T) {
		start := func(headers http.Header) (*selectStalledWriter, <-chan struct{}) {
			writer := &selectStalledWriter{
				ResponseRecorder: httptest.NewRecorder(),
				writing:          make(chan struct{}),
				resume:           make(chan struct{}),
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				mux.ServeHTTP(writer, windowSelectRequest(t.Context(), req, headers))
			}()
			synctest.Wait()
			return writer, done
		}
		first, firstDone := start(nil)
		large, largeDone := start(compressed)
		if s := budget.Stats(); s.Reserved != s.Limit || s.Overflow != 0 || s.Exclusive != 1 || s.Oversized != 0 {
			t.Errorf("oversized read should wait for the first writer: %+v", s)
		}
		close(first.resume)
		<-firstDone
		synctest.Wait()
		select {
		case <-large.writing:
		default:
			t.Error("oversized Select did not reach its write")
		}
		later, laterDone := start(nil)
		if s := budget.Stats(); s.Reserved != s.Limit || s.Overflow <= 0 || s.Waiting != s.Limit/2 || s.Oversized != 1 {
			t.Errorf("small read should wait while the oversized write holds overflow: %+v", s)
		}
		close(large.resume)
		<-largeDone
		close(later.resume)
		<-laterDone

		for i, response := range []struct {
			got, want *httptest.ResponseRecorder
		}{{first.ResponseRecorder, wantSmall}, {large.ResponseRecorder, wantLarge}, {later.ResponseRecorder, wantSmall}} {
			got, want := response.got, response.want
			if want.Code != http.StatusOK || got.Code != want.Code || !bytes.Equal(got.Body.Bytes(), want.Body.Bytes()) ||
				!reflect.DeepEqual(got.Header(), want.Header()) {
				t.Errorf("response %d differs: codes %d/%d, headers %v/%v, body lengths %d/%d",
					i, got.Code, want.Code, got.Header(), want.Header(), got.Body.Len(), want.Body.Len())
			}
		}
		if s := budget.Stats(); s.Reserved+s.Overflow != 0 || s.Waiting != 0 || s.Oversized != 1 {
			t.Errorf("after all writes: %+v", s)
		}
	})
}

type selectStalledWriter struct {
	*httptest.ResponseRecorder
	writing chan struct{}
	resume  chan struct{}
	first   sync.Once
}

func (w *selectStalledWriter) Write(b []byte) (int, error) {
	w.first.Do(func() {
		close(w.writing)
		<-w.resume
	})
	return w.ResponseRecorder.Write(b)
}
