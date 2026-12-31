package prometheus

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	"github.com/golang/snappy"
	metrics "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/prometheus/prompb"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"
)

func TestOwnerWriteRequestMetrics(t *testing.T) {
	reg := metrics.NewPedanticRegistry()
	m, err := prommetrics.NewOwner(reg)
	if err != nil {
		t.Fatal(err)
	}
	sink := new(otlpRecordingSink)
	rcv, err := New(Options{Listen: "127.0.0.1:0", Metrics: m, OTLP: &OTLPOptions{Enabled: true}}, sink)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rcv.Stop)

	now := time.Now().UnixMilli()
	good := prompb.TimeSeries{Labels: []prompb.Label{{Name: "__name__", Value: "metric"}},
		Samples: []prompb.Sample{{Timestamp: now, Value: 1}, {Timestamp: now + 1, Value: 2}}}
	bad := good
	bad.Labels = nil
	push := func(series prompb.TimeSeries) *http.Request {
		return writeRequest("one", "", remoteWrite(t, series))
	}
	otlp := func() *http.Request {
		body, err := otlpFixture(t, "gauge").MarshalJSON()
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest(http.MethodPost, "/otlp/v1/metrics", bytes.NewReader(body))
		r.Header.Set(TenantHeader, "one")
		r.Header.Set("Content-Type", otlpJSON)
		return r
	}
	unknownProto := push(good)
	unknownProto.URL.Path = "/api/v1/write"
	unknownProto.Header.Set("Content-Type", "application/x-protobuf;proto=future")
	badOTLP := otlp()
	badOTLP.Header.Set("Content-Type", "invalid")
	for _, tc := range []struct {
		name     string
		request  *http.Request
		rejected error
		failed   error
		status   int
		contains string
		body     string
	}{
		{name: "accepted", request: push(good), status: 200},
		{name: "invalid labels", request: push(bad), status: 400},
		{name: "first final status", request: unknownProto, status: 400, contains: "proto=future"},
		{name: "missing tenant", request: writeRequest("", "", remoteWrite(t, good)), status: 401},
		{name: "owner unavailable", request: push(good), failed: prom.ErrWriteOwnerUnavailable, status: 500, body: "send data to ingesters: DoBatch: InstancesCount <= 0\n"},
		{name: "journal failure", request: push(good), failed: errors.New("journal failed"), status: 503, body: "durable write unavailable\n"},
		{name: "otlp accepted", request: otlp(), status: 200},
		{name: "otlp partial", request: otlp(), rejected: errors.New("some points rejected"), status: 200, contains: "partial_success"},
		{name: "otlp invalid type", request: badOTLP, status: 415},
		{name: "otlp journal failure", request: otlp(), failed: errors.New("journal failed"), status: 503, body: `{"code":14,"message":"durable write unavailable"}`},
		{name: "otlp owner unavailable", request: otlp(), failed: prom.ErrWriteOwnerUnavailable, status: 503, body: `{"code":13,"message":"send data to ingesters: DoBatch: InstancesCount \u003c= 0"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sink.reject, sink.err = tc.rejected, tc.failed
			w := httptest.NewRecorder()
			rcv.server.Handler.ServeHTTP(w, tc.request)
			if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.contains) {
				t.Fatalf("got %d %q, want %d containing %q", w.Code, w.Body, tc.status, tc.contains)
			}
			if tc.body != "" && w.Body.String() != tc.body {
				t.Fatalf("body = %q, want %q", w.Body, tc.body)
			}
			switch {
			case errors.Is(tc.failed, prom.ErrWriteOwnerUnavailable):
				expectRetryAfter(t, w, 6, 9)
			case tc.failed != nil && w.Header().Get("Retry-After") != "1":
				t.Fatalf("Retry-After = %q, want 1", w.Header().Get("Retry-After"))
			}
		})
	}

	t.Run("aborted empty RW2", func(t *testing.T) {
		raw, err := (&writev2.Request{Symbols: []string{""}}).Marshal()
		if err != nil {
			t.Fatal(err)
		}
		r := writeRequest("one", "", snappy.Encode(nil, raw))
		r.Header.Set("Content-Type", "application/x-protobuf;proto="+writeV2Proto)
		defer func() {
			got := recover()
			err, _ := got.(error)
			if !errors.Is(err, http.ErrAbortHandler) {
				t.Fatalf("expected abort, got %v", got)
			}
		}()
		rcv.server.Handler.ServeHTTP(httptest.NewRecorder(), r)
	})

	response := httptest.NewRecorder()
	promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	got := response.Body.String()
	for _, want := range []string{
		`prom_write_request_duration_seconds_count{route="remote_write",status_code="200"} 1`,
		`prom_write_request_duration_seconds_count{route="remote_write",status_code="400"} 2`,
		`prom_write_request_duration_seconds_count{route="remote_write",status_code="401"} 1`,
		`prom_write_request_duration_seconds_count{route="remote_write",status_code="500"} 1`,
		`prom_write_request_duration_seconds_count{route="remote_write",status_code="503"} 1`,
		`prom_write_request_duration_seconds_count{route="otlp",status_code="200"} 2`,
		`prom_write_request_duration_seconds_count{route="otlp",status_code="415"} 1`,
		`prom_write_request_duration_seconds_count{route="otlp",status_code="503"} 2`,
		`prom_write_request_duration_seconds_bucket{route="remote_write",status_code="200",le="2.5"} 1`,
		`prom_write_request_duration_seconds_bucket{route="remote_write",status_code="200",le="+Inf"} 1`,
		`prom_write_rejected_points_total{reason="invalid_labels",route="remote_write"} 2`,
		"prom_write_otlp_partial_success_total 1",
	} {
		if !strings.Contains(got, want+"\n") {
			t.Errorf("missing %s in exposition", want)
		}
	}
	const requestCount = "prom_write_request_duration_seconds_count{"
	if count := strings.Count(got, requestCount); count != 8 {
		t.Errorf("unexpected statuses (%d) in exposition", count)
	}
	expectInstanceRejections(t, reg, 0, 0)
}

func TestOwnerWriteMetricsKeepFirstStatus(t *testing.T) {
	reg := metrics.NewRegistry()
	m, err := prommetrics.NewOwner(reg)
	if err != nil {
		t.Fatal(err)
	}
	rcv := &Receiver{metrics: m}
	handler := rcv.observeWrite(prommetrics.RemoteWrite, func(w http.ResponseWriter, r *http.Request) {
		if prommetrics.Arrival(r.Context()).IsZero() {
			t.Error("missing arrival at handler entry")
		}
		w.WriteHeader(400)
		w.WriteHeader(200)
		_, _ = fmt.Fprint(w, "sent")
	})
	response := httptest.NewRecorder()
	handler(response, httptest.NewRequest(http.MethodPost, "/api/v1/push", nil))
	if response.Code != 400 || response.Body.String() != "sent" {
		t.Fatalf("got %d %q", response.Code, response.Body)
	}
}
