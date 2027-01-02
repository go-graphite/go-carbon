package prometheus

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/golang/snappy"
	metrics "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/prompb"
	"google.golang.org/grpc/codes"
)

const (
	inflightBytesMetric      = "prom_write_inflight_request_bytes"
	inflightBytesLimitMetric = "prom_write_inflight_request_bytes_limit"
	instanceRejectionsMetric = "cortex_distributor_instance_rejected_requests_total"
)

func newInflightBytesReceiver(t *testing.T, opts Options, sink Sink) (*Receiver, *metrics.Registry) {
	t.Helper()
	reg := metrics.NewPedanticRegistry()
	m, err := prommetrics.NewOwner(reg)
	if err != nil {
		t.Fatal(err)
	}
	opts.Listen, opts.Metrics = "127.0.0.1:0", m
	rcv, err := New(opts, sink)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rcv.Stop)
	return rcv, reg
}

func inflightWriteBody(t *testing.T) ([]byte, int64) {
	t.Helper()
	body := remoteWrite(t, prompb.TimeSeries{
		Labels:  []prompb.Label{{Name: "__name__", Value: "metric"}},
		Samples: []prompb.Sample{{Timestamp: time.Now().UnixMilli(), Value: 1}},
	})
	raw, err := snappy.DecodedLen(body)
	if err != nil {
		t.Fatal(err)
	}
	return body, int64(len(body) + raw)
}

func expectInflightBytesGauge(t *testing.T, reg *metrics.Registry, name string, want int64) {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == name {
			if len(family.Metric) != 1 || family.Metric[0].GetGauge().GetValue() != float64(want) {
				t.Fatalf("%s = %v, want %d", name, family.Metric, want)
			}
			return
		}
	}
	t.Fatalf("gauge %s missing", name)
}

func expectInstanceRejections(t *testing.T, reg *metrics.Registry, count, bytes int) {
	t.Helper()
	exposition := fmt.Sprintf(`# HELP %[1]s Requests rejected for exceeding a per-instance limit.
# TYPE %[1]s counter
%[1]s{reason="distributor_max_inflight_push_requests"} %[2]d
%[1]s{reason="distributor_max_inflight_push_requests_bytes"} %[3]d
`, instanceRejectionsMetric, count, bytes)
	if err := testutil.GatherAndCompare(reg, strings.NewReader(exposition), instanceRejectionsMetric); err != nil {
		t.Fatal(err)
	}
}

func awaitInflightTest[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case value := <-ch:
		return value
	case <-timer.C:
		t.Fatal("timed out waiting for the request")
		var zero T
		return zero
	}
}

func inflightTestResponse(rcv *Receiver, req *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	rcv.server.Handler.ServeHTTP(w, req)
	return w
}

func expectInflightBytesRejection(t *testing.T, w *httptest.ResponseRecorder, status int, message string) {
	t.Helper()
	want := "the write request has been rejected because the distributor exceeded the allowed total size in bytes of inflight push requests (err-mimir-distributor-max-inflight-push-requests-bytes). To adjust the related limit, configure -distributor.instance-limits.max-inflight-push-requests-bytes, or contact your service administrator."
	if status == http.StatusInternalServerError {
		want += "\n"
	}
	if w.Code != status || message != want {
		t.Fatalf("byte rejection = %d %q, want %d %q", w.Code, message, status, want)
	}
	expectRetryAfter(t, w, 48, 96)
}

func expectRetryAfter(t *testing.T, w *httptest.ResponseRecorder, minRetry, maxRetry int) {
	t.Helper()
	retry, err := strconv.Atoi(w.Header().Get("Retry-After"))
	if err != nil || retry < minRetry || retry > maxRetry {
		t.Fatalf("Retry-After = %q, want %d–%d seconds", w.Header().Get("Retry-After"), minRetry, maxRetry)
	}
}

func TestWriteInflightBytesAdmission(t *testing.T) {
	body, charge := inflightWriteBody(t)
	count, limit := 2, 2*charge
	entered, durable := make(chan struct{}, count), make(chan struct{})
	rcv, reg := newInflightBytesReceiver(t, Options{MaxInflightRequests: &count, MaxInflightRequestBytes: limit},
		appendFunc(func(ctx context.Context, _ string, _ []prom.WriteSeries) (error, error) {
			entered <- struct{}{}
			select {
			case <-durable:
				return nil, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}))
	release := sync.OnceFunc(func() { close(durable) })
	defer release()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	expectInflightBytesGauge(t, reg, inflightBytesLimitMetric, limit)

	start := func() <-chan *httptest.ResponseRecorder {
		done := make(chan *httptest.ResponseRecorder, 1)
		go func() { done <- inflightTestResponse(rcv, writeRequest("one", "", body).WithContext(ctx)) }()
		awaitInflightTest(t, entered)
		return done
	}
	first := start()
	expectInflightBytesGauge(t, reg, inflightBytesMetric, charge)

	reject := func(req *http.Request) *httptest.ResponseRecorder {
		req.Header.Set("Retry-Attempt", "20")
		return inflightTestResponse(rcv, req.WithContext(ctx))
	}

	// Content-Length rejection must happen before the first read.
	bigWire := writeRequest("one", "", nil)
	bigWire.ContentLength = limit + 1
	bigWire.Body = unreadInflightBody{}
	w := reject(bigWire)
	expectInflightBytesRejection(t, w, http.StatusInternalServerError, w.Body.String())

	// The compressed body fits in the remaining budget, but the declared
	// decoded length does not. Its truncated frame must never be decoded.
	oversized := snappy.Encode(nil, make([]byte, limit+1))
	w = reject(writeRequest("one", "", oversized[:2]))
	expectInflightBytesRejection(t, w, http.StatusInternalServerError, w.Body.String())

	// An unknown-length upload cannot bypass the wire reservation.
	chunked := writeRequest("one", "", make([]byte, limit+1))
	chunked.ContentLength = -1
	w = reject(chunked)
	expectInflightBytesRejection(t, w, http.StatusInternalServerError, w.Body.String())
	expectInflightBytesGauge(t, reg, inflightBytesMetric, charge)

	second := start()
	expectInflightBytesGauge(t, reg, inflightBytesMetric, limit)
	w = reject(bigWire)
	if w.Code != http.StatusInternalServerError || w.Body.String() != inflightRequestsMessage+"\n" {
		t.Fatalf("full slots returned %d %q with Retry-After %q", w.Code, w.Body, w.Header().Get("Retry-After"))
	}
	expectRetryAfter(t, w, 48, 96)
	expectInstanceRejections(t, reg, 1, 3)
	release()
	for _, done := range []<-chan *httptest.ResponseRecorder{first, second} {
		if w := awaitInflightTest(t, done); w.Code != http.StatusOK || w.Body.Len() != 0 {
			t.Fatalf("admitted request returned %d %q", w.Code, w.Body)
		}
	}
	expectInflightBytesGauge(t, reg, inflightBytesMetric, 0)
}

type unreadInflightBody struct{}

func (unreadInflightBody) Read([]byte) (int, error) { panic("over-budget body read") }
func (unreadInflightBody) Close() error             { return nil }

type inflightResponseRecorder struct {
	*httptest.ResponseRecorder
	onWriteHeader func()
}

func (w inflightResponseRecorder) WriteHeader(status int) {
	w.onWriteHeader()
	w.ResponseRecorder.WriteHeader(status)
}

func TestWriteInflightBytesReleaseAndParity(t *testing.T) {
	body, charge := inflightWriteBody(t)
	badProto := snappy.Encode(nil, []byte{0xff})
	for _, tc := range []struct {
		name      string
		body      []byte
		held      int64
		wantCode  int
		sinkError error
	}{
		{name: "success", body: body, held: charge, wantCode: http.StatusOK},
		{name: "invalid snappy", body: []byte{0xff}, held: 1, wantCode: http.StatusBadRequest},
		{name: "invalid protobuf", body: badProto, held: int64(len(badProto) + 1), wantCode: http.StatusBadRequest},
		{name: "durability error", body: body, held: charge, wantCode: http.StatusServiceUnavailable, sinkError: errors.New("commit failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sink := appendFunc(func(context.Context, string, []prom.WriteSeries) (error, error) { return nil, tc.sinkError })
			off, offReg := newInflightBytesReceiver(t, Options{}, sink)
			rcv, reg := newInflightBytesReceiver(t, Options{MaxInflightRequestBytes: tc.held}, sink)
			want := inflightTestResponse(off, writeRequest("one", "", tc.body))
			if want.Code != tc.wantCode {
				t.Fatalf("byte limit disabled returned %d %q, want status %d", want.Code, want.Body, tc.wantCode)
			}
			expectInflightBytesGauge(t, offReg, inflightBytesLimitMetric, 0)
			got := inflightResponseRecorder{httptest.NewRecorder(), func() {
				expectInflightBytesGauge(t, reg, inflightBytesMetric, tc.held)
			}}
			rcv.server.Handler.ServeHTTP(got, writeRequest("one", "", tc.body))
			if got.Code != want.Code || got.Body.String() != want.Body.String() || !reflect.DeepEqual(got.Header(), want.Header()) {
				t.Fatalf("byte limit enabled returned %d %q %v, want %d %q %v",
					got.Code, got.Body, got.Header(), want.Code, want.Body, want.Header())
			}
			expectInflightBytesGauge(t, reg, inflightBytesMetric, 0)
			expectInstanceRejections(t, reg, 0, 0)
		})
	}
}

func TestWriteInflightBytesClientCancel(t *testing.T) {
	body, charge := inflightWriteBody(t)
	entered := make(chan struct{})
	rcv, reg := newInflightBytesReceiver(t, Options{MaxInflightRequestBytes: charge},
		appendFunc(func(ctx context.Context, _ string, _ []prom.WriteSeries) (error, error) {
			close(entered)
			<-ctx.Done()
			return nil, ctx.Err()
		}))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan *httptest.ResponseRecorder, 1)
	go func() { finished <- inflightTestResponse(rcv, writeRequest("one", "", body).WithContext(ctx)) }()
	awaitInflightTest(t, entered)
	expectInflightBytesGauge(t, reg, inflightBytesMetric, charge)
	cancel()
	if w := awaitInflightTest(t, finished); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("canceled request returned %d %q", w.Code, w.Body)
	}
	expectInflightBytesGauge(t, reg, inflightBytesMetric, 0)
}

type inflightTypedSink struct{ appendFunc }

func (s inflightTypedSink) AppendPrometheusTyped(ctx context.Context, tenant string, batch []prom.WriteSeries, _ publicprom.AuxiliaryBatch, _ time.Time) (error, error) {
	return s.AppendPrometheus(ctx, tenant, batch)
}

func TestOTLPAndRemoteWriteShareInflightBytes(t *testing.T) {
	body, charge := inflightWriteBody(t)
	const room = 128
	limit := charge + room
	entered, durable := make(chan struct{}), make(chan struct{})
	rcv, reg := newInflightBytesReceiver(t, Options{OTLP: &OTLPOptions{Enabled: true}, MaxInflightRequestBytes: limit},
		inflightTypedSink{appendFunc(func(context.Context, string, []prom.WriteSeries) (error, error) {
			close(entered)
			<-durable
			return nil, nil
		})})
	release := sync.OnceFunc(func() { close(durable) })
	defer release()
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- inflightTestResponse(rcv, writeRequest("one", "", body)) }()
	awaitInflightTest(t, entered)

	otlp := func(body []byte, encoding string, chunked bool) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/otlp/v1/metrics", bytes.NewReader(body))
		req.Header.Set(TenantHeader, "one")
		req.Header.Set("Content-Type", otlpJSON)
		req.Header.Set("Content-Encoding", encoding)
		req.Header.Set("Retry-Attempt", "20")
		if chunked {
			req.ContentLength = -1
		}
		return inflightTestResponse(rcv, req)
	}
	checkSuccess := func(w *httptest.ResponseRecorder) {
		t.Helper()
		if w.Code != http.StatusOK || w.Body.String() != "{}" {
			t.Fatalf("OTLP returned %d %q", w.Code, w.Body)
		}
	}
	checkRejection := func(t *testing.T, w *httptest.ResponseRecorder) {
		t.Helper()
		var status struct {
			Code    codes.Code `json:"code"`
			Message string     `json:"message"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &status); err != nil || status.Code != codes.Internal {
			t.Fatalf("OTLP body = %q, want Internal status: %v", w.Body, err)
		}
		expectInflightBytesRejection(t, w, http.StatusServiceUnavailable, status.Message)
	}

	exact := []byte(strings.Repeat(" ", room-2) + "{}")
	larger := append([]byte(" "), exact...)
	checkSuccess(otlp(exact, "", true))
	checkRejection(t, otlp(larger, "", false))
	for _, encoding := range []string{"gzip", "lz4", "zstd"} {
		t.Run(encoding, func(t *testing.T) {
			checkSuccess(otlp(compressOTLP(t, []byte("{}"), encoding), encoding, false))
			compressed := compressOTLP(t, larger, encoding)
			if len(compressed) > room {
				t.Fatalf("%s wire fixture is %d bytes, want at most %d", encoding, len(compressed), room)
			}
			checkRejection(t, otlp(compressed, encoding, true))
		})
	}
	expectInflightBytesGauge(t, reg, inflightBytesMetric, charge)
	expectInstanceRejections(t, reg, 0, 4)
	release()
	if w := awaitInflightTest(t, done); w.Code != http.StatusOK {
		t.Fatalf("remote-write returned %d %q", w.Code, w.Body)
	}
	checkSuccess(otlp(larger, "", false))
	expectInflightBytesGauge(t, reg, inflightBytesMetric, 0)
}

// spec: The Prometheus receiver admits at most 6 concurrent 16-byte reservations with a 96-byte write budget.
func TestPerfInflightBytesConcurrentReservations(t *testing.T) {
	const limit, size, requests = 96, 16, 32
	rcv := &Receiver{maxInflightRequestBytes: limit}
	start := make(chan struct{})
	results := make(chan *requestBodyBytes, requests)
	for range requests {
		go func() {
			<-start
			b, _ := rcv.reserveRequestBody(size)
			results <- b
		}()
	}
	close(start)
	var admitted []*requestBodyBytes
	for range requests {
		if b := awaitInflightTest(t, results); b != nil {
			admitted = append(admitted, b)
		}
	}
	if got := rcv.inflightRequestBytes.Load(); got != limit || len(admitted) != limit/size {
		t.Fatalf("admitted %d requests using %d bytes, want %d using %d", len(admitted), got, limit/size, limit)
	}
	var released sync.WaitGroup
	for _, b := range admitted {
		released.Go(b.release)
	}
	released.Wait()
	if got := rcv.inflightRequestBytes.Load(); got != 0 {
		t.Fatalf("bytes after release = %d", got)
	}
}
