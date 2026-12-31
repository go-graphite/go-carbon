package carbonserver

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/mimirblocks"
	"github.com/go-graphite/go-carbon/prom"
)

type historyErrorRecorder struct {
	*httptest.ResponseRecorder
	err error
}

func (r *historyErrorRecorder) SetSelectHistoryError(err error) { r.err = err }

func TestPromHistoryDiscoveryFailureInProcess(t *testing.T) {
	const tenant = "example.history"
	var staleIndex bytes.Buffer
	encoder := gzip.NewWriter(&staleIndex)
	_, err := io.WriteString(encoder, `{"version":2,"updated_at":1000000000,"blocks":[]}`)
	selectMust(t, err)
	selectMust(t, encoder.Close())

	for _, tc := range []struct {
		name, diagnostic string
		index            []byte
		target           mimirblocks.DiscoveryError
	}{
		{
			name: "stale", index: staleIndex.Bytes(), target: &mimirblocks.StaleBucketIndexError{},
			diagnostic: "the bucket index is too old. It was last updated at 2001-09-09T01:46:40Z, which exceeds the maximum allowed staleness period of 1h0m0s (err-mimir-bucket-index-too-old)",
		},
		{
			name: "corrupt", index: []byte("damaged"), target: &mimirblocks.CorruptBucketIndexError{},
			diagnostic: "bucket index corrupted",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			selectMust(t, os.WriteFile(filepath.Join(dir, "bucket-index.json.gz"), tc.index, 0600))
			history, err := prompart.OpenHistorySources(t.Context(), map[string]prompart.HistorySource{
				tenant: {FileBucket: dir, Sync: mimirblocks.SyncConfig{SyncInterval: time.Hour}},
			})
			selectMust(t, err)
			t.Cleanup(func() { selectMust(t, history.Close()) })
			listener := NewCarbonserverListener(nil)
			listener.SetPromHistory(history)
			listener.httpServer = &http.Server{Handler: listener.newHTTPMux()}

			for _, route := range []struct{ path, label string }{
				{path: prom.SelectPath},
				{path: promLabelsPath},
				{path: promLabelValuesPath, label: "__name__"},
			} {
				req := func() *http.Request {
					body := selectField([]byte{8, 1}, 2, []byte(tenant))
					body = append(body, 0x20, 1, 0x28, 100)
					if route.label != "" {
						body = selectField(body, 8, []byte(route.label))
					}
					return httptest.NewRequestWithContext(t.Context(), http.MethodPost, route.path, bytes.NewReader(body))
				}
				local := &historyErrorRecorder{ResponseRecorder: httptest.NewRecorder()}
				result, limit := listener.SelectInProcess(local, req())
				if result != nil || limit != nil || local.Code != 500 || local.err == nil || local.err.Error() != tc.diagnostic {
					t.Fatalf("%s local response: %d %v %v %v", route.path, local.Code, result, limit, local.err)
				}
				switch tc.target.(type) {
				case *mimirblocks.StaleBucketIndexError:
					var stale *mimirblocks.StaleBucketIndexError
					if !errors.As(local.err, &stale) || stale.UpdatedAt.Unix() != 1000000000 {
						t.Fatalf("stale error lost its index timestamp: %v", local.err)
					}
				case *mimirblocks.CorruptBucketIndexError:
					var corrupt *mimirblocks.CorruptBucketIndexError
					if !errors.As(local.err, &corrupt) || errors.Unwrap(corrupt) == nil {
						t.Fatalf("corrupt index error lost its decoder cause: %v", local.err)
					}
				}
				wire := &historyErrorRecorder{ResponseRecorder: httptest.NewRecorder()}
				listener.InProcessHandler().ServeHTTP(wire, req())
				if wire.err != nil || wire.Code != 500 || wire.Body.String() != "sealed Prometheus data unavailable\n" {
					t.Fatalf("%s wire response: %d %q %v", route.path, wire.Code, wire.Body, wire.err)
				}
			}
		})
	}
}

func TestPromHistorySampleRemoteReadRetainsEmptySeries(t *testing.T) {
	source, _, _ := newSelectFixtureBlock(t)
	const tenant = "example.history"
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{tenant: filepath.Dir(source)})
	selectMust(t, err)
	t.Cleanup(func() { selectMust(t, history.Close()) })
	listener := NewCarbonserverListener(nil)
	listener.SetPromHistory(history)
	listener.httpServer = &http.Server{Handler: listener.newHTTPMux()}
	req := prom.SelectRequest{
		Tenant: tenant, Start: 11, End: 11,
		Matchers: []prom.Matcher{{Name: "__name__", Value: "demo_scalar", Type: "="}},
	}
	headers := http.Header{}
	headers.Set(prom.SelectMetadataHeader, "chunks")
	for _, remoteRead := range []bool{false, true} {
		if remoteRead {
			headers.Set(prom.SelectRemoteReadHeader, "1")
		}
		recorder := httptest.NewRecorder()
		result, limit := listener.SelectInProcess(recorder, windowSelectRequest(t.Context(), req, headers))
		if recorder.Code != http.StatusOK || limit != nil || result == nil {
			t.Fatalf("sample remote read %t: %d %+v %v", remoteRead, recorder.Code, result, limit)
		}
		if !remoteRead && len(result.Series) != 0 ||
			remoteRead && (len(result.Series) != 1 || len(result.Series[0].Samples) != 0 ||
				result.Series[0].Labels.Get("__name__") != "demo_scalar") {
			t.Fatalf("sample remote read %t: series %+v", remoteRead, result.Series)
		}
	}
}
