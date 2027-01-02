package prometheus

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	metrics "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/prompb"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

const inflightRequestsMessage = "the write request has been rejected because the distributor exceeded the allowed number of inflight push requests (err-mimir-distributor-max-inflight-push-requests). To adjust the related limit, configure -distributor.instance-limits.max-inflight-push-requests, or contact your service administrator."

type inflightLimitProbeBody struct{ reads int }

func (body *inflightLimitProbeBody) Read([]byte) (int, error) {
	body.reads++
	return 0, io.EOF
}

func (*inflightLimitProbeBody) Close() error { return nil }

// spec: Remote write and OTLP share a finite receiver concurrency limit, and requests above it are rejected before their bodies are read.
func TestPerfWriteInflightRequestLimit(t *testing.T) {
	protobufStatus, err := proto.Marshal(&statuspb.Status{Code: int32(codes.Internal), Message: inflightRequestsMessage})
	if err != nil {
		t.Fatal(err)
	}
	jsonStatus := fmt.Sprintf(`{"code":13,"message":%q}`, inflightRequestsMessage)
	configured := 3
	for _, tc := range []struct {
		name  string
		limit *int
	}{
		{name: "default"},
		{name: "configured", limit: &configured},
	} {
		t.Run(tc.name, func(t *testing.T) {
			options := Options{Listen: "127.0.0.1:0", MaxInflightRequests: tc.limit, OTLP: &OTLPOptions{Enabled: true}}
			limit, err := options.InflightRequestLimit()
			if err != nil || limit <= 0 || tc.limit != nil && limit != *tc.limit {
				t.Fatalf("invalid effective concurrency limit: %d, %v", limit, err)
			}
			reg := metrics.NewPedanticRegistry()
			m, err := prommetrics.NewOwner(reg)
			if err != nil {
				t.Fatal(err)
			}
			entered := make(chan struct{}, limit+1)
			durable := make(chan struct{})
			sink := appendFunc(func(context.Context, string, []prom.WriteSeries) (error, error) {
				entered <- struct{}{}
				<-durable
				return nil, nil
			})
			options.Metrics = m
			rcv, err := New(options, inflightTypedSink{sink})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(rcv.Stop)
			release := sync.OnceFunc(func() { close(durable) })
			defer release()

			const metric = "prom_write_inflight_request_limit"
			expected := fmt.Sprintf("# HELP %[1]s Maximum number of concurrent remote-write and OTLP requests admitted by the receiver.\n# TYPE %[1]s gauge\n%[1]s %[2]d\n", metric, limit)
			if err := testutil.GatherAndCompare(reg, strings.NewReader(expected), metric); err != nil {
				t.Fatal(err)
			}
			expectInstanceRejections(t, reg, 0, 0)

			body := remoteWrite(t, prompb.TimeSeries{
				Labels:  []prompb.Label{{Name: "__name__", Value: "metric"}},
				Samples: []prompb.Sample{{Timestamp: time.Now().UnixMilli(), Value: 1}},
			})
			otlpBody, err := otlpFixture(t, "gauge").MarshalProto()
			if err != nil {
				t.Fatal(err)
			}
			finished := make(chan *httptest.ResponseRecorder, limit+1)
			push := func() {
				finished <- inflightTestResponse(rcv, writeRequest("one", "", body))
			}
			go func() {
				request := httptest.NewRequest(http.MethodPost, "/otlp/v1/metrics", bytes.NewReader(otlpBody))
				request.Header.Set(TenantHeader, "one")
				request.Header.Set("Content-Type", otlpProtobuf)
				finished <- inflightTestResponse(rcv, request)
			}()
			for range limit - 1 {
				go push()
			}
			admitDeadline := time.NewTimer(2 * time.Second)
			defer admitDeadline.Stop()
			for range limit {
				select {
				case <-entered:
				case w := <-finished:
					t.Fatalf("request finished before admission: %d %q", w.Code, w.Body)
				case <-admitDeadline.C:
					t.Fatal("timed out waiting for admitted requests")
				}
			}

			var rejected int
			for _, tc := range []struct {
				name, path, contentType, attempt string
				status                           int
				responseType, message            string
				minRetry, maxRetry               int
			}{
				{"remote-write v1", "/api/v1/push", "application/x-protobuf", "", 500, "text/plain; charset=utf-8", inflightRequestsMessage + "\n", 6, 9},
				{"remote-write v2", "/api/v1/push", "application/x-protobuf;proto=" + writeV2Proto, "2", 500, "text/plain; charset=utf-8", inflightRequestsMessage + "\n", 6, 18},
				{"OTLP JSON", "/otlp/v1/metrics", otlpJSON, "3", 503, otlpJSON, jsonStatus, 12, 36},
				{"OTLP protobuf", "/otlp/v1/metrics", otlpProtobuf, "20", 503, otlpProtobuf, string(protobufStatus), 48, 96},
			} {
				t.Run(tc.name, func(t *testing.T) {
					req := httptest.NewRequest(http.MethodPost, tc.path, nil)
					probe := &inflightLimitProbeBody{}
					req.Body = probe
					req.Header.Set(TenantHeader, "one")
					req.Header.Set("Content-Type", tc.contentType)
					if tc.attempt != "" {
						req.Header.Set("Retry-Attempt", tc.attempt)
					}
					w := inflightTestResponse(rcv, req)
					if probe.reads != 0 {
						t.Fatalf("over-limit request body read %d times", probe.reads)
					}
					if w.Code != tc.status || w.Body.String() != tc.message || w.Header().Get("Content-Type") != tc.responseType {
						t.Fatalf("overload = %d %q (%s), want %d %q (%s)", w.Code, w.Body, w.Header().Get("Content-Type"), tc.status, tc.message, tc.responseType)
					}
					expectRetryAfter(t, w, tc.minRetry, tc.maxRetry)
					if tc.contentType == "application/x-protobuf;proto="+writeV2Proto {
						for _, kind := range []string{"Samples", "Histograms", "Exemplars"} {
							header := "X-Prometheus-Remote-Write-" + kind + "-Written"
							if got := w.Header().Get(header); got != "0" {
								t.Errorf("%s = %q, want 0", header, got)
							}
						}
					}
				})
				rejected++
				expectInstanceRejections(t, reg, rejected, 0)
			}
			release()
			for range limit {
				w := awaitInflightTest(t, finished)
				if w.Code != http.StatusOK || w.Body.Len() != 0 {
					t.Fatalf("admitted request returned %d %q", w.Code, w.Body)
				}
			}
			push()
			if w := <-finished; w.Code != http.StatusOK || w.Body.Len() != 0 {
				t.Fatalf("request after release returned %d %q", w.Code, w.Body)
			}
			expectInstanceRejections(t, reg, rejected, 0)
		})
	}
}
