package carbonserver

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/prompb"
)

func TestPromHistorySourceChunks(t *testing.T) {
	listener, _, _, bucket := newSelectFixtureSources(t, promwire.QueryLimits{MaxSamples: 4})
	const tenant = "example.history"
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{tenant: bucket})
	selectMust(t, err)
	listener.SetPromHistory(history)
	selectMust(t, listener.Listen("127.0.0.1:0"))

	headers := http.Header{}
	headers.Set(prom.SelectChunksHeader, prom.SelectSourceChunksMode)
	req := prom.SelectRequest{Tenant: tenant, Start: 20, End: 20,
		Matchers: []prom.Matcher{{Name: "__name__", Value: "demo_scalar", Type: "="}}}
	fetch := func(req prom.SelectRequest, headers http.Header) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		listener.InProcessHandler().ServeHTTP(w, windowSelectRequest(t.Context(), req, headers))
		return w
	}
	raw := fetch(req, headers)
	if raw.Code != http.StatusOK || raw.Header().Get(prom.SelectChunksHeader) != prom.SelectSourceChunksMode {
		t.Fatalf("wire response: %d %v %q", raw.Code, raw.Header(), raw.Body)
	}
	wire, err := prom.ReadSelectChunks(raw.Body)
	selectMust(t, err)
	w := httptest.NewRecorder()
	got, limit := listener.SelectInProcess(w, windowSelectRequest(t.Context(), req, headers))
	if w.Code != http.StatusOK || limit != nil || got == nil || len(got.Series) != 0 ||
		!reflect.DeepEqual(got.ChunkSeries, wire) || len(wire) != 1 || len(wire[0].Chunks) != 1 {
		t.Fatalf("typed response: %d %+v %v, wire %+v", w.Code, got, limit, wire)
	}
	typedChunks := got.ChunkSeries
	c := wire[0].Chunks[0]
	if c.MinTimeMs != 10 || c.MaxTimeMs != 80 || c.Type != prompb.Chunk_XOR {
		t.Fatalf("gap-only chunk: %+v", c)
	}

	req.Matchers[0].Value = "demo_native"
	req.Start, req.End = 40, 60
	raw = fetch(req, headers)
	rows, err := prom.ReadSelectChunks(raw.Body)
	selectMust(t, err)
	if len(rows) != 1 || len(rows[0].Chunks) != 2 || rows[0].Chunks[0].Type != prompb.Chunk_HISTOGRAM ||
		rows[0].Chunks[1].Type != prompb.Chunk_FLOAT_HISTOGRAM {
		t.Fatalf("histogram chunks: %+v", rows)
	}

	req.Tenant = selectFixtureTenant
	baseline, sealed := fetch(req, nil), fetch(req, headers)
	if sealed.Code != baseline.Code || sealed.Header().Get(prom.SelectChunksHeader) != "" ||
		!bytes.Equal(sealed.Body.Bytes(), baseline.Body.Bytes()) {
		t.Fatalf("sealed decline: %d %v %x, baseline %d %x", sealed.Code, sealed.Header(), sealed.Body, baseline.Code, baseline.Body)
	}

	req.Tenant = tenant
	headers.Set(prom.SelectChunkBytesHeader, "1")
	limited := fetch(req, headers)
	if limited.Code != http.StatusBadRequest || limited.Header().Get(prom.SelectChunksHeader) != "" ||
		!bytes.Contains(limited.Body.Bytes(), []byte(promwire.FetchedChunkBytesLimit)) {
		t.Fatalf("chunk bytes limit: %d %v %q", limited.Code, limited.Header(), limited.Body)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	w = httptest.NewRecorder()
	got, limit = listener.SelectInProcess(w, windowSelectRequest(ctx, req, headers))
	if got != nil || limit != nil || w.Header().Get(prom.SelectChunksHeader) != "" || w.Body.Len() != 0 {
		t.Fatalf("canceled response: %+v, %v, %v %q", got, limit, w.Header(), w.Body)
	}

	selectMust(t, history.Close())
	// Reading the typed payload after unmapping the block must be safe.
	if !bytes.Equal(typedChunks[0].Chunks[0].Data, c.Data) {
		t.Fatal("source chunk response was invalidated by close")
	}
}

func TestPromHistorySourceChunksCutover(t *testing.T) {
	listener, _, _, bucket := newSelectFixtureSources(t, promwire.QueryLimits{})
	cutover := int64(50)
	history, err := prompart.OpenHistorySources(t.Context(), map[string]prompart.HistorySource{
		selectFixtureTenant: {FileBucket: bucket, CutoverMS: &cutover},
	})
	selectMust(t, err)
	listener.SetPromHistory(history)
	mux := listener.newHTTPMux()
	headers := http.Header{}
	headers.Set(prom.SelectChunksHeader, prom.SelectSourceChunksMode)
	req := prom.SelectRequest{Tenant: selectFixtureTenant, Start: 20, End: 49,
		Matchers: []prom.Matcher{{Name: "__name__", Value: "demo_scalar", Type: "="}}}
	for _, end := range []int64{49, 50, 80} {
		req.End = end
		got := httptest.NewRecorder()
		mux.ServeHTTP(got, windowSelectRequest(t.Context(), req, headers))
		accepted := got.Header().Get(prom.SelectChunksHeader) == prom.SelectSourceChunksMode
		if got.Code != 200 || accepted != (end < cutover) {
			t.Fatalf("end %d: %d, accepted=%t", end, got.Code, accepted)
		}
		if accepted {
			rows, err := prom.ReadSelectChunks(got.Body)
			selectMust(t, err)
			if len(rows) != 1 || len(rows[0].Chunks) != 1 || rows[0].Chunks[0].MaxTimeMs != 80 {
				t.Fatalf("chunk crossing cutover: %+v", rows)
			}
		}
	}
}
