package http

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/points"
)

type perfReadCounter struct {
	io.Reader
	reads int
}

func (counter *perfReadCounter) Read(dst []byte) (int, error) {
	counter.reads++
	return counter.Reader.Read(dst)
}

// spec: An HTTP ingest request declaring more than 64 MiB is rejected without reading its body.
func TestPerfHTTPReceiverBodyLimit(t *testing.T) {
	const budget = 64 << 20
	options := NewOptions()
	if options.MaxMessageSize == 0 || options.MaxMessageSize > budget {
		t.Fatalf("HTTP ingest admits %d declared bytes, want a positive limit within 64 MiB", options.MaxMessageSize)
	}
	var delivered int
	receiver := &HTTP{maxMessageSize: options.MaxMessageSize, out: func(*points.Points) { delivered++ }}
	body := &perfReadCounter{Reader: strings.NewReader("example.metric 1 2\n")}
	request := httptest.NewRequest(http.MethodPost, "/", body)
	request.ContentLength = budget + 1
	response := httptest.NewRecorder()
	receiver.ServeHTTP(response, request)
	if response.Code < 400 || body.reads != 0 || delivered != 0 {
		t.Fatalf("oversized HTTP ingest status=%d body reads=%d delivered=%d", response.Code, body.reads, delivered)
	}
	receiver.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", strings.NewReader("example.metric 1 2\n")))
	if delivered != 1 {
		t.Fatalf("small HTTP ingest delivered %d point batches, want 1", delivered)
	}
}
