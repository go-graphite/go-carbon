package carbonserver

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.uber.org/zap"
)

// spec: Prometheus Select reads at most 1 MiB plus 1 byte to reject an oversized request body.
func TestPerfPromSelectRequestLimit(t *testing.T) {
	listener := &CarbonserverListener{}
	assertLimitedRequestRead(t, promSelectPath, 1<<20, func(w http.ResponseWriter, r *http.Request) {
		listener.promSelectHandler(w, r, nil)
	})
}

// spec: Namespace hash requests read at most 16 MiB plus 1 byte to reject an oversized namespace list.
func TestPerfNamespaceHashRequestLimit(t *testing.T) {
	listener := &CarbonserverListener{metrics: &metricStruct{}, accessLogger: zap.NewNop()}
	assertLimitedRequestRead(t, "/metrics/namespace-hashes/", 16<<20, listener.namespaceHashesHandler)
}

func assertLimitedRequestRead(t *testing.T, path string, limit int, handler http.HandlerFunc) {
	t.Helper()
	const excess = 2
	body := &io.LimitedReader{R: repeatingNewlines{}, N: int64(limit + excess)}
	response := httptest.NewRecorder()
	handler(response, httptest.NewRequest(http.MethodPost, path, body))
	if body.N != excess-1 || response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "invalid") {
		t.Fatalf("oversized request read %d bytes, status %d, body %q", int64(limit+excess)-body.N, response.Code, response.Body.String())
	}
}

type repeatingNewlines struct{}

func (repeatingNewlines) Read(data []byte) (int, error) {
	for index := range data {
		data[index] = '\n'
	}
	return len(data), nil
}
