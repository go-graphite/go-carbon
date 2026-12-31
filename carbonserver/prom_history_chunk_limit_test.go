package carbonserver

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
)

func TestPromHistoryChunkLimitHeader(t *testing.T) {
	const rows = 5002
	root := t.TempDir()
	writeHistoryChunkLimitBlock(t, root, rows, 1)
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{selectFixtureTenant: root})
	selectMust(t, err)
	t.Cleanup(func() { selectMust(t, history.Close()) })
	listener := NewCarbonserverListener(nil)
	listener.SetPromHistory(history)
	mux := listener.newHTTPMux()

	for _, tc := range []struct {
		name       string
		chunks     int64
		series     int64
		labelsOnly bool
		source     bool
		wantBody   string
		wantIndex  string
	}{
		{name: "exact quota", chunks: rows, series: rows},
		{name: "second chunk batch", chunks: 5000, series: rows,
			wantBody: "per-tenant limit exceeded: max_fetched_chunks_per_query (limit: 5000)\n", wantIndex: "5000"},
		{name: "first chunk batch", chunks: 4999, series: rows,
			wantBody: "per-tenant limit exceeded: max_fetched_chunks_per_query (limit: 4999)\n", wantIndex: "0"},
		{name: "series phase wins", chunks: 5000, series: 5001,
			wantBody: "per-tenant limit exceeded: max_fetched_series_per_query (limit: 5001)\n"},
		{name: "source chunks second batch", chunks: 5000, series: rows, source: true,
			wantBody: "per-tenant limit exceeded: max_fetched_chunks_per_query (limit: 5000)\n", wantIndex: "5000"},
		{name: "source chunks series phase wins", chunks: 5000, series: 5001, source: true,
			wantBody: "per-tenant limit exceeded: max_fetched_series_per_query (limit: 5001)\n"},
		{name: "labels only", chunks: 5000, series: rows, labelsOnly: true,
			wantBody: "per-tenant limit exceeded: max_fetched_chunks_per_query (limit: 5000)\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy, err := promwire.LoadQueryLimitPolicy(promwire.QueryLimits{
				MaxFetchedSeries: tc.series, MaxFetchedChunks: tc.chunks,
			}, "")
			selectMust(t, err)
			listener.SetPromQueryLimits(policy)
			req := prom.SelectRequest{Tenant: selectFixtureTenant, Start: 1, End: 10, LabelsOnly: tc.labelsOnly,
				Matchers: []prom.Matcher{{Name: promwire.NameLabel, Value: "demo_metric", Type: "="}}}
			headers := http.Header{}
			if tc.source {
				headers.Set(prom.SelectChunksHeader, prom.SelectSourceChunksMode)
			}
			res := httptest.NewRecorder()
			mux.ServeHTTP(res, windowSelectRequest(t.Context(), req, headers))
			if got := res.Header().Get("X-History-Rejected-Chunk-Series-Index"); got != tc.wantIndex {
				t.Errorf("index %q, want %q", got, tc.wantIndex)
			}
			if tc.wantBody == "" {
				if res.Code != http.StatusOK {
					t.Errorf("response %d %q, want success", res.Code, res.Body)
				}
			} else if res.Code != http.StatusBadRequest || res.Body.String() != tc.wantBody {
				t.Errorf("response %d %q, want %d %q", res.Code, res.Body, http.StatusBadRequest, tc.wantBody)
			}
		})
	}
}

func writeHistoryChunkLimitBlock(t *testing.T, root string, rows, samples int) {
	t.Helper()
	const id = "00000000000000000000000001"
	dir := filepath.Join(root, id)
	selectMust(t, os.Mkdir(dir, 0700))
	selectMust(t, os.WriteFile(filepath.Join(dir, "meta.json"), []byte(`{"ulid":"`+id+`","version":1,"minTime":1,"maxTime":`+strconv.Itoa(max(samples+1, 11))+`}`), 0600))
	cw, err := chunks.NewWriter(filepath.Join(dir, "chunks"))
	selectMust(t, err)
	t.Cleanup(func() { _ = cw.Close() })
	xor := chunkenc.NewXORChunk()
	app, err := xor.Appender()
	selectMust(t, err)
	for i := 1; i <= samples; i++ {
		app.Append(0, int64(i), float64(i))
	}
	meta := []chunks.Meta{{Chunk: xor, MinTime: 1, MaxTime: int64(samples)}}
	selectMust(t, cw.WriteChunks(meta...))
	selectMust(t, cw.Close())

	iw, err := index.NewWriter(t.Context(), filepath.Join(dir, "index"))
	selectMust(t, err)
	t.Cleanup(func() { _ = iw.Close() })
	instances := make([]string, rows)
	for i := range instances {
		instances[i] = strconv.Itoa(10000 + i)
		selectMust(t, iw.AddSymbol(instances[i]))
	}
	for _, symbol := range []string{"__name__", "demo_metric", "instance"} {
		selectMust(t, iw.AddSymbol(symbol))
	}
	for i, instance := range instances {
		ls := labels.FromStrings("__name__", "demo_metric", "instance", instance)
		selectMust(t, iw.AddSeries(storage.SeriesRef(i), ls, meta...))
	}
	selectMust(t, iw.Close())
}
