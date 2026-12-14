package prometheus

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"github.com/prometheus/otlptranslator"
	"github.com/prometheus/prometheus/model/value"
	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
)

func otlpFixture(t testing.TB, name string) pmetricotlp.ExportRequest {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name+".json"))
	if !assert.NoError(t, err) {
		t.FailNow()
	}
	req := pmetricotlp.NewExportRequest()
	if !assert.NoError(t, req.UnmarshalJSON(b)) {
		t.FailNow()
	}
	return req
}

type otlpRecordingSink struct {
	stored []prom.WriteSeries
	aux    publicprom.AuxiliaryBatch
	err    error
	reject error
}

func (s *otlpRecordingSink) AppendPrometheus(_ context.Context, _ string, batch []prom.WriteSeries) (error, error) {
	return s.reject, s.err
}

func (s *otlpRecordingSink) AppendPrometheusTyped(_ context.Context, _ string, batch []prom.WriteSeries, aux publicprom.AuxiliaryBatch, _ time.Time) (error, error) {
	if s.err == nil {
		s.stored = append(s.stored, batch...)
		s.aux = aux
	}
	return s.reject, s.err
}

type otlpTestReceiver struct {
	Receiver
	settings otlpSettings
	sink     otlpRecordingSink
}

func otlpReceiver(t testing.TB, opts OTLPOptions) (*otlpTestReceiver, *[]prom.WriteSeries) {
	t.Helper()
	settings, err := opts.settings(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	rcv := &otlpTestReceiver{
		Receiver: Receiver{header: TenantHeader, requests: make(chan struct{}, 32), now: time.Now, maxLabels: 30},
		settings: settings,
	}
	return rcv, &rcv.sink.stored
}

func (rcv *otlpTestReceiver) serveOTLP(w http.ResponseWriter, r *http.Request) {
	rcv.Receiver.serveOTLP(w, r, rcv.settings, &rcv.sink)
}

func otlpRequest(t testing.TB, rcv *otlpTestReceiver, req pmetricotlp.ExportRequest, tenant, contentType, encoding string) *httptest.ResponseRecorder {
	t.Helper()
	var body []byte
	var err error
	if contentType == otlpJSON {
		body, err = req.MarshalJSON()
	} else {
		body, err = req.MarshalProto()
	}
	if !assert.NoError(t, err) {
		t.FailNow()
	}
	body = compressOTLP(t, body, encoding)
	r := httptest.NewRequest(http.MethodPost, "/otlp/v1/metrics", bytes.NewReader(body))
	if tenant == "" {
		tenant = "anonymous"
	}
	r.Header.Set(TenantHeader, tenant)
	r.Header.Set("Content-Type", contentType)
	r.Header.Set("Content-Encoding", encoding)
	w := httptest.NewRecorder()
	rcv.serveOTLP(w, r)
	return w
}

func compressOTLP(t testing.TB, body []byte, encoding string) []byte {
	t.Helper()
	var b bytes.Buffer
	var writer io.WriteCloser
	switch encoding {
	case "gzip":
		writer = gzip.NewWriter(&b)
	case "lz4":
		lz := lz4.NewWriter(&b)
		if err := lz.Apply(lz4.BlockSizeOption(lz4.Block64Kb)); err != nil {
			t.Fatal(err)
		}
		writer = lz
	case "zstd":
		var err error
		writer, err = zstd.NewWriter(&b, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(1024), zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithLowerEncoderMem(true))
		if !assert.NoError(t, err) {
			t.FailNow()
		}
	case "snappy":
		writer = snappy.NewBufferedWriter(&b)
	default:
		return body
	}
	_, err := writer.Write(body)
	if !assert.NoError(t, err) {
		t.FailNow()
	}
	if !assert.NoError(t, writer.Close()) {
		t.FailNow()
	}
	return b.Bytes()
}

func otlpResponse(t testing.TB, w *httptest.ResponseRecorder) pmetricotlp.ExportResponse {
	t.Helper()
	if !assert.Equal(t, http.StatusOK, w.Code, w.Body.String()) {
		t.FailNow()
	}
	r := pmetricotlp.NewExportResponse()
	if w.Header().Get("Content-Type") == otlpJSON {
		if !assert.NoError(t, r.UnmarshalJSON(w.Body.Bytes())) {
			t.FailNow()
		}
	} else {
		if !assert.NoError(t, r.UnmarshalProto(w.Body.Bytes())) {
			t.FailNow()
		}
	}
	return r
}

func otlpStoredPoints(t testing.TB, stored []prom.WriteSeries, tenant string) map[string][]points.Point {
	t.Helper()
	result := make(map[string][]points.Point)
	for _, p := range stored {
		gotTenant, ls, err := prom.Parse(p.Name)
		if !assert.NoError(t, err) {
			t.FailNow()
		}
		if !assert.Equal(t, tenant, gotTenant) {
			t.FailNow()
		}
		var name string
		var suffix string
		for _, l := range ls {
			switch l.Name {
			case "__name__":
				name = l.Value
			case "le", "quantile":
				suffix += ";" + l.Name + "=" + l.Value
			}
		}
		result[name+suffix] = p.Data
	}
	return result
}

func TestOTLPFixtures(t *testing.T) {
	cases := []struct {
		fixture string
		want    map[string]float64
		drop    string
	}{
		{"gauge", map[string]float64{"cpu_load_ratio": 7.5}, ""},
		{"counter-cumulative", map[string]float64{"http_requests_total": 7.5}, ""},
		{"counter-delta", map[string]float64{"http_requests_total": 7.5}, "deltaTemporality"},
		{"updown-cumulative", map[string]float64{"queue_size_bytes": 7.5}, ""},
		{"updown-delta", map[string]float64{"queue_size_bytes": 7.5}, "deltaTemporality"},
		{"histogram-cumulative", map[string]float64{"request_duration_seconds_sum": 4.5, "request_duration_seconds_count": 6, "request_duration_seconds_bucket;le=0.5": 1, "request_duration_seconds_bucket;le=1": 3, "request_duration_seconds_bucket;le=+Inf": 6}, ""},
		{"histogram-delta", map[string]float64{"request_duration_seconds_sum": 4.5, "request_duration_seconds_count": 6, "request_duration_seconds_bucket;le=0.5": 1, "request_duration_seconds_bucket;le=1": 3, "request_duration_seconds_bucket;le=+Inf": 6}, "deltaTemporality"},
		{"summary", map[string]float64{"response_size_bytes_sum": 4.5, "response_size_bytes_count": 6, "response_size_bytes;quantile=0.5": 0.75, "response_size_bytes;quantile=0.99": 2}, ""},
		{"exponential-cumulative", nil, ""},
		{"exponential-delta", nil, "deltaTemporality"},
		{"counter-unspecified", nil, "invalidTemporality"},
		{"histogram-unspecified", nil, "invalidTemporality"},
	}
	for _, tc := range cases {
		t.Run(tc.fixture, func(t *testing.T) {
			for _, allowDelta := range []bool{false, true} {
				rcv, stored := otlpReceiver(t, OTLPOptions{TranslationStrategy: string(otlptranslator.UnderscoreEscapingWithSuffixes), AllowDeltaTemporality: allowDelta})
				w := otlpRequest(t, rcv, otlpFixture(t, tc.fixture), "tenant", otlpProtobuf, "")
				dropped := tc.drop != "" && !(allowDelta && tc.drop == "deltaTemporality")
				if dropped {
					assert.Empty(t, *stored)
					assert.Equal(t, http.StatusBadRequest, w.Code)
					var status statuspb.Status
					if assert.NoError(t, proto.Unmarshal(w.Body.Bytes(), &status)) {
						assert.Contains(t, status.Message, "otlp parse error: invalid temporality and type combination for metric")
					}
					continue
				}
				otlpResponse(t, w)
				if strings.HasPrefix(tc.fixture, "exponential") {
					if !assert.Len(t, *stored, 1) {
						t.FailNow()
					}
					if !assert.Len(t, (*stored)[0].Samples, 1) {
						t.FailNow()
					}
					hp := (*stored)[0].Samples[0].Histogram
					if !assert.NotNil(t, hp) {
						t.FailNow()
					}
					if !assert.Equal(t, uint64(2), hp.Int.Count) {
						t.FailNow()
					}
					if !assert.Equal(t, 1.5, hp.Int.Sum) {
						t.FailNow()
					}
					if !assert.Equal(t, int64(1700000000123), (*stored)[0].Samples[0].Timestamp) {
						t.FailNow()
					}
					continue
				}
				want := make(map[string][]points.Point)
				for name, value := range tc.want {
					want[name] = []points.Point{{Value: value, Timestamp: 1700000000123}}
				}
				if !assert.Equal(t, want, otlpStoredPoints(t, *stored, "tenant")) {
					t.FailNow()
				}
			}
		})
	}
}

func TestOTLPResourcesAndNames(t *testing.T) {
	for _, tc := range []struct {
		strategy string
		metric   string
		host     string
		label    string
	}{
		{"", "odd_metric", "host_name", "key_private"},
		{"UnderscoreEscapingWithSuffixes", "odd_metric_seconds", "host_name", "key_private"},
		{"NoUTF8EscapingWithSuffixes", "odd.metric-名_seconds", "host.name", "_private"},
		{"NoTranslation", "odd.metric-名", "host.name", "_private"},
	} {
		t.Run(tc.strategy, func(t *testing.T) {
			rcv, stored := otlpReceiver(t, OTLPOptions{TranslationStrategy: tc.strategy, PromoteResourceAttributes: []string{"host.name", "cloud.region", "service.namespace", "service.instance.id"}})
			resp := otlpResponse(t, otlpRequest(t, rcv, otlpFixture(t, "resource"), "resource.tenant", otlpJSON, ""))
			if !assert.Zero(t, resp.PartialSuccess().RejectedDataPoints()) {
				t.FailNow()
			}
			if !assert.Len(t, *stored, 2) {
				t.FailNow()
			}
			for _, p := range *stored {
				tenant, ls, err := prom.Parse(p.Name)
				if !assert.NoError(t, err) {
					t.FailNow()
				}
				if !assert.Equal(t, "resource.tenant", tenant) {
					t.FailNow()
				}
				attrs := make(map[string]string)
				for _, l := range ls {
					attrs[l.Name] = l.Value
				}
				if !assert.Equal(t, "shop/checkout", attrs["job"]) {
					t.FailNow()
				}
				if !assert.Equal(t, "pod/1", attrs["instance"]) {
					t.FailNow()
				}
				if attrs["__name__"] == "target_info" {
					if !assert.Equal(t, "node-1", attrs[tc.host]) {
						t.FailNow()
					}
					if !assert.Equal(t, 1.0, p.Data[0].Value) {
						t.FailNow()
					}
					if !assert.NotContains(t, attrs, "service_name") {
						t.FailNow()
					}
					if !assert.NotContains(t, attrs, "service.name") {
						t.FailNow()
					}
				} else {
					if !assert.Equal(t, tc.metric, attrs["__name__"]) {
						t.FailNow()
					}
					if !assert.Equal(t, "point-wins", attrs[tc.host]) {
						t.FailNow()
					}
					if !assert.Equal(t, "yes", attrs[tc.label]) {
						t.FailNow()
					}
					if !assert.NotContains(t, attrs, "other.attr") {
						t.FailNow()
					}
					if !assert.NotContains(t, attrs, "other_attr") {
						t.FailNow()
					}
					if tc.host == "host_name" {
						if !assert.Equal(t, "eu-west", attrs["cloud_region"]) {
							t.FailNow()
						}
						if !assert.Equal(t, "shop", attrs["service_namespace"]) {
							t.FailNow()
						}
					} else {
						if !assert.Equal(t, "eu-west", attrs["cloud.region"]) {
							t.FailNow()
						}
						if !assert.Equal(t, "shop", attrs["service.namespace"]) {
							t.FailNow()
						}
					}
					if !assert.Equal(t, "ok", attrs["label___multi"]) {
						t.FailNow()
					}
					if strings.HasPrefix(tc.host, "host_") {
						if !assert.Equal(t, "dash;dot", attrs["a_b"]) {
							t.FailNow()
						}
					} else {
						if !assert.Equal(t, "dot", attrs["a.b"]) {
							t.FailNow()
						}
						if !assert.Equal(t, "dash", attrs["a-b"]) {
							t.FailNow()
						}
					}
				}
			}
		})
	}
}

func TestOTLPScopeAndTargetInfo(t *testing.T) {
	rcv, stored := otlpReceiver(t, OTLPOptions{KeepIdentifyingResourceAttributes: true, PromoteScopeMetadata: true})
	resp := otlpResponse(t, otlpRequest(t, rcv, otlpFixture(t, "resource"), "", otlpProtobuf, ""))
	if !assert.Zero(t, resp.PartialSuccess().RejectedDataPoints()) {
		t.FailNow()
	}
	for _, p := range *stored {
		_, ls, err := prom.Parse(p.Name)
		if !assert.NoError(t, err) {
			t.FailNow()
		}
		attrs := make(map[string]string)
		for _, l := range ls {
			attrs[l.Name] = l.Value
		}
		if attrs["__name__"] == "target_info" {
			if !assert.Equal(t, "checkout", attrs["service_name"]) {
				t.FailNow()
			}
			if !assert.NotContains(t, attrs, "otel_scope_name") {
				t.FailNow()
			}
		} else {
			if !assert.Equal(t, "test-scope", attrs["otel_scope_name"]) {
				t.FailNow()
			}
			if !assert.Equal(t, "1.0", attrs["otel_scope_version"]) {
				t.FailNow()
			}
			if !assert.Equal(t, "scope-value", attrs["otel_scope_scope_attr"]) {
				t.FailNow()
			}
		}
	}
}

func TestOTLPEncoding(t *testing.T) {
	for _, contentType := range []string{otlpJSON, otlpProtobuf} {
		for _, encoding := range []string{"", "gzip", "lz4", "zstd"} {
			t.Run(contentType+"/"+encoding, func(t *testing.T) {
				rcv, stored := otlpReceiver(t, OTLPOptions{})
				otlpResponse(t, otlpRequest(t, rcv, otlpFixture(t, "gauge"), "", contentType, encoding))
				if !assert.Equal(t, map[string][]points.Point{"cpu_load": {{Value: 7.5, Timestamp: 1700000000123}}}, otlpStoredPoints(t, *stored, "anonymous")) {
					t.FailNow()
				}
			})
		}
	}
}

func TestOTLPUnsupportedWireFormat(t *testing.T) {
	const encodingError = `unsupported compression: %s. Only "gzip", "lz4", "zstd", or no compression supported`
	const typeError = "unsupported content type: %s, supported: [application/json, application/x-protobuf]"
	req := otlpFixture(t, "gauge")
	for _, contentType := range []string{otlpJSON, otlpProtobuf} {
		var body []byte
		var err error
		if contentType == otlpJSON {
			body, err = req.MarshalJSON()
		} else {
			body, err = req.MarshalProto()
		}
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name, mime, encoding, responseType, message string
			body                                        []byte
		}{
			{"identity", contentType, "identity", contentType, fmt.Sprintf(encodingError, "identity"), body},
			{"snappy framed", contentType, "snappy", contentType, fmt.Sprintf(encodingError, "snappy"), compressOTLP(t, body, "snappy")},
			{"snappy block", contentType, "snappy", contentType, fmt.Sprintf(encodingError, "snappy"), snappy.Encode(nil, body)},
			{"uppercase encoding", contentType, "GZIP", contentType, fmt.Sprintf(encodingError, "GZIP"), body},
			{"stacked encoding", contentType, "gzip, zstd", contentType, fmt.Sprintf(encodingError, "gzip, zstd"), body},
			{"parameter", contentType + "; charset=utf-8", "", otlpProtobuf, fmt.Sprintf(typeError, contentType+"; charset=utf-8"), body},
			{"uppercase media type", strings.ToUpper(contentType), "gzip", otlpProtobuf, fmt.Sprintf(typeError, strings.ToUpper(contentType)), body},
			{"encoding checked first", "text/plain", "br", otlpProtobuf, fmt.Sprintf(encodingError, "br"), body},
			{"missing content type", "", "", otlpProtobuf, fmt.Sprintf(typeError, ""), body},
		} {
			t.Run(contentType+"/"+tc.name, func(t *testing.T) {
				rcv, stored := otlpReceiver(t, OTLPOptions{})
				// Successful header validation would reach the size limit.
				rcv.settings.maxSize = 1
				r := httptest.NewRequest(http.MethodPost, "/otlp/v1/metrics", bytes.NewReader(tc.body))
				r.Header.Set(TenantHeader, "anonymous")
				r.Header.Set("Content-Type", tc.mime)
				r.Header.Set("Content-Encoding", tc.encoding)
				w := httptest.NewRecorder()
				rcv.serveOTLP(w, r)
				if w.Code != http.StatusUnsupportedMediaType || w.Header().Get("Content-Type") != tc.responseType ||
					w.Header().Get("X-Content-Type-Options") != "nosniff" || w.Header().Get("Content-Length") != strconv.Itoa(w.Body.Len()) || len(*stored) != 0 {
					t.Fatalf("unexpected response or samples: %d %v %q, %v", w.Code, w.Header(), w.Body.Bytes(), *stored)
				}
				st := &statuspb.Status{}
				var err error
				if tc.responseType == otlpJSON {
					err = json.Unmarshal(w.Body.Bytes(), st)
				} else {
					err = proto.Unmarshal(w.Body.Bytes(), st)
				}
				if err != nil || st.Code != http.StatusUnsupportedMediaType || st.Message != tc.message {
					t.Fatalf("unexpected OTLP error: %v, %v", st, err)
				}
			})
		}
	}
}

func TestOTLPStaleAndNaN(t *testing.T) {
	rcv, stored := otlpReceiver(t, OTLPOptions{})

	req := otlpFixture(t, "gauge")
	ps := req.Metrics().ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Gauge().DataPoints()
	stale := ps.AppendEmpty()
	ps.At(0).Attributes().CopyTo(stale.Attributes())
	stale.SetTimestamp(ps.At(0).Timestamp() + 1_000_000_000)
	stale.SetFlags(pmetric.DefaultDataPointFlags.WithNoRecordedValue(true))
	const payload = uint64(0x7ff8000000000042)
	ps.At(0).SetDoubleValue(math.Float64frombits(payload))
	resp := otlpResponse(t, otlpRequest(t, rcv, req, "", otlpProtobuf, ""))
	if !assert.Zero(t, resp.PartialSuccess().RejectedDataPoints()) {
		t.FailNow()
	}
	if !assert.Len(t, *stored, 1) {
		t.FailNow()
	}
	if !assert.Len(t, (*stored)[0].Data, 2) {
		t.FailNow()
	}
	if !assert.Equal(t, payload, math.Float64bits((*stored)[0].Data[0].Value)) {
		t.FailNow()
	}
	if !assert.Equal(t, uint64(value.StaleNaN), math.Float64bits((*stored)[0].Data[1].Value)) {
		t.FailNow()
	}
}

func TestOTLPHTTPErrors(t *testing.T) {
	for _, tc := range []struct {
		name, method, tenant, contentType, encoding, body string
		limit                                             uint32
		chunked                                           bool
		code                                              int
	}{
		{"method", "GET", "t", otlpJSON, "", "{}", 1024, false, 405},
		{"tenant", "POST", "", otlpJSON, "", "{}", 1024, false, 401},
		{"multiple-tenants", "POST", "first|second|first", otlpJSON, "", "{}", 1024, false, 422},
		{"type", "POST", "t", "text/plain", "", "{}", 1024, false, 415},
		{"encoding", "POST", "t", otlpJSON, "br", "{}", 1024, false, 415},
		{"protobuf", "POST", "t", otlpProtobuf, "", "bad", 1024, false, 400},
		{"json", "POST", "t", otlpJSON, "", "bad", 1024, false, 400},
		{"gzip", "POST", "t", otlpJSON, "gzip", "bad", 1024, false, 400},
		{"zstd", "POST", "t", otlpJSON, "zstd", "bad", 1024, false, 400},
		{"size", "POST", "t", otlpJSON, "", "{}", 1, false, 413},
		{"chunked-size", "POST", "t", otlpJSON, "", "{}", 1, true, 413},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rcv, stored := otlpReceiver(t, OTLPOptions{})
			rcv.settings.maxSize = int64(tc.limit)
			r := httptest.NewRequest(tc.method, "/otlp/v1/metrics", strings.NewReader(tc.body))
			if tc.chunked {
				r.ContentLength = -1
			}
			r.Header.Set(TenantHeader, tc.tenant)
			r.Header.Set("Content-Type", tc.contentType)
			r.Header.Set("Content-Encoding", tc.encoding)
			w := httptest.NewRecorder()
			rcv.serveOTLP(w, r)
			if !assert.Equal(t, tc.code, w.Code, w.Body.String()) {
				t.FailNow()
			}
			if !assert.Empty(t, *stored) {
				t.FailNow()
			}
			switch tc.code {
			case http.StatusMethodNotAllowed:
				if w.Body.Len() != 0 || len(w.Header()) != 0 {
					t.Fatalf("unexpected method response: %q, %v", w.Body.String(), w.Header())
				}
				return
			case http.StatusUnauthorized:
				if w.Body.String() != "no org id\n" || w.Header().Get("Content-Type") != "text/plain; charset=utf-8" ||
					w.Header().Get("X-Content-Type-Options") != "nosniff" {
					t.Fatalf("unexpected auth response: %q, %v", w.Body.String(), w.Header())
				}
				return
			case http.StatusUnprocessableEntity:
				if w.Body.String() != "too many tenant IDs present in the request. max: 1 actual: 2\n" {
					t.Fatalf("unexpected multi-tenant response: %q", w.Body.String())
				}
				return
			}
			if tc.contentType == otlpJSON {
				var status map[string]interface{}
				if !assert.NoError(t, json.Unmarshal(w.Body.Bytes(), &status)) {
					t.FailNow()
				}
				if !assert.NotEmpty(t, status["message"]) {
					t.FailNow()
				}
			} else {
				var status statuspb.Status
				if !assert.NoError(t, proto.Unmarshal(w.Body.Bytes(), &status)) {
					t.FailNow()
				}
				if !assert.NotEmpty(t, status.Message) {
					t.FailNow()
				}
			}
		})
	}
}

func TestOTLPDecompressionLimit(t *testing.T) {
	for _, encoding := range []string{"gzip", "lz4", "zstd"} {
		t.Run(encoding, func(t *testing.T) {
			rcv, stored := otlpReceiver(t, OTLPOptions{})
			rcv.settings.maxSize = 1024
			body := compressOTLP(t, bytes.Repeat([]byte(" "), 2048), encoding)
			if !assert.Less(t, len(body), 1024) {
				t.FailNow()
			}
			r := httptest.NewRequest("POST", "/otlp/v1/metrics", bytes.NewReader(body))
			r.Header.Set(TenantHeader, "anonymous")
			r.Header.Set("Content-Type", otlpJSON)
			r.Header.Set("Content-Encoding", encoding)
			w := httptest.NewRecorder()
			rcv.serveOTLP(w, r)
			if !assert.Equal(t, 413, w.Code, w.Body.String()) {
				t.FailNow()
			}
			if !assert.Empty(t, *stored) {
				t.FailNow()
			}
		})
	}
}

func TestOTLPLZ4Errors(t *testing.T) {
	frame := compressOTLP(t, []byte("{}"), "lz4")
	for _, tc := range []struct {
		name        string
		contentType string
		body        []byte
		limit       uint32
		status      int
		message     string
	}{
		{"json magic", otlpJSON, []byte("bad frame"), 1024, 400, "read write request: lz4: bad magic number"},
		{"protobuf magic", otlpProtobuf, []byte("bad frame"), 1024, 400, "decompress lz4: lz4: bad magic number"},
		{"json truncated", otlpJSON, frame[:8], 1024, 400, "read write request: unexpected EOF"},
		{"protobuf truncated", otlpProtobuf, frame[:8], 1024, 400, "decompress lz4: unexpected EOF"},
		{"decoded limit", otlpJSON, compressOTLP(t, bytes.Repeat([]byte(" "), 2048), "lz4"), 1024, 413,
			"the incoming OTLP request has been rejected because its message size is larger than the allowed limit of 1024 bytes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rcv, stored := otlpReceiver(t, OTLPOptions{})
			rcv.settings.maxSize = int64(tc.limit)
			r := httptest.NewRequest(http.MethodPost, "/otlp/v1/metrics", bytes.NewReader(tc.body))
			r.Header.Set(TenantHeader, "anonymous")
			r.Header.Set("Content-Type", tc.contentType)
			r.Header.Set("Content-Encoding", "lz4")
			w := httptest.NewRecorder()
			rcv.serveOTLP(w, r)
			assert.Equal(t, tc.status, w.Code)
			assert.Equal(t, tc.contentType, w.Header().Get("Content-Type"))
			assert.Empty(t, *stored)
			if tc.contentType == otlpJSON {
				var response struct {
					Code    int
					Message string
				}
				if assert.NoError(t, json.Unmarshal(w.Body.Bytes(), &response)) {
					assert.Equal(t, tc.status, response.Code)
					assert.True(t, strings.HasPrefix(response.Message, tc.message), response.Message)
				}
			} else {
				var response statuspb.Status
				if assert.NoError(t, proto.Unmarshal(w.Body.Bytes(), &response)) {
					assert.Equal(t, int32(tc.status), response.Code)
					assert.Equal(t, tc.message, response.Message)
				}
			}
		})
	}
}

func TestOTLPLZ4FirstFrame(t *testing.T) {
	body, err := otlpFixture(t, "gauge").MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	first := compressOTLP(t, body, "lz4")
	req := otlpFixture(t, "gauge")
	req.Metrics().ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).SetName("second_frame")
	second, err := req.MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	// Prefix the first metrics frame with a skippable frame and append
	// another valid metrics frame. Only the first metrics frame is ingested.
	skip := []byte{0x50, 0x2a, 0x4d, 0x18, 3, 0, 0, 0, 'a', 'b', 'c'}
	input := append(append(skip, first...), compressOTLP(t, second, "lz4")...)
	rcv, stored := otlpReceiver(t, OTLPOptions{})
	r := httptest.NewRequest(http.MethodPost, "/otlp/v1/metrics", bytes.NewReader(input))
	r.Header.Set(TenantHeader, "anonymous")
	r.Header.Set("Content-Type", otlpProtobuf)
	r.Header.Set("Content-Encoding", "lz4")
	w := httptest.NewRecorder()
	rcv.serveOTLP(w, r)
	otlpResponse(t, w)
	assert.Equal(t, map[string][]points.Point{"cpu_load": {{Value: 7.5, Timestamp: 1700000000123}}}, otlpStoredPoints(t, *stored, "anonymous"))
}

func TestOTLPConversionKeepsValidPoints(t *testing.T) {
	rcv, stored := otlpReceiver(t, OTLPOptions{})
	req := otlpFixture(t, "gauge")
	metrics := req.Metrics().ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics()
	invalid := metrics.AppendEmpty()
	invalid.SetName("invalid")
	invalid.SetEmptySum().DataPoints().AppendEmpty().SetIntValue(1)
	w := otlpRequest(t, rcv, req, "", otlpProtobuf, "")
	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Len(t, *stored, 1)
	var status statuspb.Status
	if assert.NoError(t, proto.Unmarshal(w.Body.Bytes(), &status)) {
		assert.Equal(t, int32(400), status.Code)
		assert.Equal(t, `otlp parse error: invalid temporality and type combination for metric "invalid"`, status.Message)
	}
}

func TestOTLPRouteOffByDefault(t *testing.T) {
	var opts Options
	if _, err := toml.Decode("listen = \"127.0.0.1:0\"\n", &opts); err != nil {
		t.Fatal(err)
	}
	sink := new(otlpRecordingSink)
	rcv, err := New(opts, sink)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rcv.Stop)
	for path, want := range map[string]int{"/otlp/v1/metrics": 404, "/api/v1/push": 200} {
		w := httptest.NewRecorder()
		body := snappy.Encode(nil, nil)
		request := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		request.Header.Set(TenantHeader, "tenant")
		rcv.server.Handler.ServeHTTP(w, request)
		assert.Equal(t, want, w.Code, path)
	}
}

func TestOTLPRouteAndSharedAdmission(t *testing.T) {
	var opts Options
	_, err := toml.Decode(`listen = "127.0.0.1:0"
tenant-header = "X-Tenant"
[otlp]
enabled = true
translation-strategy = "NoTranslation"
allow-delta-temporality = true
`, &opts)
	if err != nil {
		t.Fatal(err)
	}
	sink := new(otlpRecordingSink)
	rcv, err := New(opts, sink)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rcv.Stop)
	rcv.tokens = map[string][sha256.Size]byte{"native": sha256.Sum256([]byte("secret"))}
	body, err := otlpFixture(t, "counter-delta").MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	send := func(token, tenant string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, "/otlp/v1/metrics", bytes.NewReader(body))
		request.Header.Set("X-Tenant", tenant)
		request.Header.Set("Content-Type", otlpProtobuf)
		request.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		rcv.server.Handler.ServeHTTP(w, request)
		return w
	}
	w := send("wrong", "native")
	assert.Equal(t, http.StatusUnauthorized, w.Code)
	assert.Equal(t, "Bearer", w.Header().Get("WWW-Authenticate"))
	assert.Empty(t, sink.stored)
	for range cap(rcv.requests) {
		rcv.requests <- struct{}{}
	}
	w = send("secret", "native")
	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
	assert.Equal(t, "1", w.Header().Get("Retry-After"))
	assert.Empty(t, sink.stored)
	for range cap(rcv.requests) {
		<-rcv.requests
	}
	sink.err = errors.New("journal failed")
	w = send("secret", "native")
	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
	assert.Equal(t, "1", w.Header().Get("Retry-After"))
	assert.Empty(t, sink.stored)
	sink.err = nil
	otlpResponse(t, send("secret", "native"))
	if assert.Len(t, sink.stored, 1) {
		gotTenant, ls, err := prom.Parse(sink.stored[0].Name)
		assert.NoError(t, err)
		assert.Equal(t, "native", gotTenant)
		assert.Contains(t, ls, prom.Label{Name: "__name__", Value: "http.requests"})
	}
}

func TestOTLPInvalidOptions(t *testing.T) {
	opts := Options{
		Listen: "127.0.0.1:0",
		OTLP:   &OTLPOptions{Enabled: true, TranslationStrategy: "typo"},
	}
	_, err := New(opts, new(otlpRecordingSink))
	assert.ErrorContains(t, err, "unknown OTLP translation strategy")
}

func TestOTLPHistogramWithoutSum(t *testing.T) {
	req := otlpFixture(t, "histogram-cumulative")
	h := req.Metrics().ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Histogram().DataPoints().At(0)
	h.RemoveSum()
	rcv, stored := otlpReceiver(t, OTLPOptions{})
	otlpResponse(t, otlpRequest(t, rcv, req, "", otlpProtobuf, ""))
	got := otlpStoredPoints(t, *stored, "anonymous")
	if !assert.Len(t, got, 4) {
		t.FailNow()
	}
	if !assert.NotContains(t, got, "request_duration_sum") {
		t.FailNow()
	}
	if !assert.Contains(t, got, "request_duration_bucket;le=+Inf") {
		t.FailNow()
	}
}

func TestOTLPTargetInfoDedupAndInterpolation(t *testing.T) {
	req := otlpFixture(t, "resource")
	rms := req.Metrics().ResourceMetrics()
	ps := rms.At(0).ScopeMetrics().At(0).Metrics().At(0).Gauge().DataPoints()
	ps.At(0).CopyTo(ps.AppendEmpty())
	ps.At(1).SetTimestamp(ps.At(0).Timestamp() + 600_000_000_000)
	rms.At(0).CopyTo(rms.AppendEmpty())
	rcv, stored := otlpReceiver(t, OTLPOptions{})
	otlpResponse(t, otlpRequest(t, rcv, req, "", otlpProtobuf, ""))
	got := otlpStoredPoints(t, *stored, "anonymous")
	if !assert.Len(t, got["target_info"], 5) {
		t.FailNow()
	}
	for i, point := range got["target_info"] {
		if !assert.Equal(t, points.Point{Value: 1, Timestamp: 1700000000123 + int64(i*150_000)}, point) {
			t.FailNow()
		}
	}

	// Identifying attributes alone do not produce target_info.
	req = otlpFixture(t, "resource")
	attrs := req.Metrics().ResourceMetrics().At(0).Resource().Attributes()
	attrs.Remove("host.name")
	attrs.Remove("cloud.region")
	attrs.Remove("other.attr")
	rcv, stored = otlpReceiver(t, OTLPOptions{})
	otlpResponse(t, otlpRequest(t, rcv, req, "", otlpProtobuf, ""))
	if !assert.NotContains(t, otlpStoredPoints(t, *stored, "anonymous"), "target_info") {
		t.FailNow()
	}
}
