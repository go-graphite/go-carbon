package carbonserver

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/NYTimes/gziphandler"
	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
)

func TestPromSelectMemoryBudgetParity(t *testing.T) {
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
		chunkCap  string
		compress  string
		wantCode  int
		streamed  uint64
		exclusive uint64
	}{
		{name: "shared", budget: 8 << 20, wantCode: http.StatusOK, streamed: 1},
		{name: "bounded", budget: 192 << 10, wantCode: http.StatusOK, streamed: 1},
		{name: "bounded with original chunk byte count", budget: 192 << 10, chunkCap: "10000000", wantCode: http.StatusOK, streamed: 1},
		{name: "over-envelope row", budget: 1, wantCode: http.StatusOK, exclusive: 1},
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
			if want.Code != tc.wantCode || got.Code != want.Code || !bytes.Equal(got.Body.Bytes(), want.Body.Bytes()) ||
				!reflect.DeepEqual(got.Header(), want.Header()) {
				t.Fatalf("Select differs: codes %d/%d, headers %v/%v, body lengths %d/%d",
					got.Code, want.Code, got.Header(), want.Header(), got.Body.Len(), want.Body.Len())
			}
			if tc.compress != "" && got.Header().Get("Content-Encoding") != tc.compress {
				t.Fatalf("Content-Encoding = %q, want %q", got.Header().Get("Content-Encoding"), tc.compress)
			}
			if s := budget.Stats(); s.Reserved != 0 || s.Waiting != 0 || s.Overflow != 0 || s.Peak == 0 ||
				s.Peak > s.Limit || s.Streamed != tc.streamed || s.Exclusive != tc.exclusive {
				t.Fatalf("budget outcome: %+v", s)
			}
		})
	}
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

func TestPromSelectMemoryHoldsBudgetThroughWrite(t *testing.T) {
	block, _, _ := newSelectFixtureBlock(t)
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{selectFixtureTenant: filepath.Dir(block)})
	selectMust(t, err)
	listener := NewCarbonserverListener(nil)
	listener.SetPromHistory(history)
	t.Cleanup(func() { selectMust(t, listener.Stop()) })
	budget := selectmem.New(1 << 20)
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
		if s := budget.Stats(); s.Reserved != s.Limit || s.Waiting != s.Limit {
			t.Errorf("while first write is stalled: %+v", s)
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
		if s := budget.Stats(); s.Reserved != 0 || s.Waiting != 0 {
			t.Fatalf("reservation leak: %+v", s)
		}
	})
}

type selectStalledWriter struct {
	*httptest.ResponseRecorder
	writing chan struct{}
	resume  chan struct{}
}

func (w *selectStalledWriter) Write(b []byte) (int, error) {
	close(w.writing)
	<-w.resume
	return w.ResponseRecorder.Write(b)
}
