package ruler

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"google.golang.org/protobuf/encoding/protowire"
)

func queryHex(t *testing.T, data string) []byte {
	t.Helper()
	raw, err := hex.DecodeString(data)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestDecodeQueryProtobuf(t *testing.T) {
	// Golden values from CarbonAPI's public result format.
	scalar, err := decodeQueryProtobuf(queryHex(t, "0801320c09555555555555d53f10e807"))
	if err != nil || len(scalar) != 1 || scalar[0].T != 1000 || math.Float64bits(scalar[0].F) != 0x3fd5555555555555 {
		t.Fatalf("scalar = %v, %v", scalar, err)
	}
	vector, err := decodeQueryProtobuf(queryHex(t, "08012a230a210a05726f7574650a04c3a93c261100000000000000c018e2ffffffffffffffff01"))
	if err != nil || len(vector) != 1 || vector[0].T != -30 || vector[0].F != -2 || vector[0].Metric.Get("route") != "é<&" {
		t.Fatalf("vector = %v, %v", vector, err)
	}
	for _, bits := range []uint64{0, 1 << 63, value.StaleNaN, value.NormalNaN, 0x7ff0000000000001, 0xfff0000000000000} {
		sample := protowire.AppendFixed64([]byte{0x09}, bits)
		raw := protowire.AppendBytes([]byte{0x08, 0x01, 0x32}, sample)
		got, err := decodeQueryProtobuf(raw)
		if err != nil || len(got) != 1 || got[0].T != 0 || math.Float64bits(got[0].F) != bits {
			t.Fatalf("scalar bits %#x = %v, %v", bits, got, err)
		}
	}
	empty, err := decodeQueryProtobuf(queryHex(t, "08012a00"))
	if err != nil || len(empty) != 0 {
		t.Fatalf("empty vector = %v, %v", empty, err)
	}
}

func TestDecodeQueryProtobufHistogram(t *testing.T) {
	raw := queryHex(t, "08012a60125e0a085f5f6e616d655f5f0a0964656d6f5f68697374124411000000000000184019000000000000144029fca9f1d24d62503f39000000000000f03f420408011001520800000000000000405a0210016a080000000000000840700318e807")
	got, err := decodeQueryProtobuf(raw)
	want := histogramwire.Histogram{Timestamp: 1000, Float: &histogram.FloatHistogram{
		CounterResetHint: histogram.GaugeType, ZeroThreshold: 0.001, ZeroCount: 1, Count: 6, Sum: 5,
		NegativeSpans: []histogram.Span{{Offset: -1, Length: 1}}, NegativeBuckets: []float64{2},
		PositiveSpans: []histogram.Span{{Length: 1}}, PositiveBuckets: []float64{3},
	}}
	if err != nil || len(got) != 1 || got[0].Metric.Get("__name__") != "demo_hist" ||
		!want.Equal(histogramwire.Histogram{Timestamp: got[0].T, Float: got[0].H}) {
		t.Fatalf("histogram = %v, %v", got, err)
	}
	negativeZero := math.Float64frombits(1 << 63)
	custom := &histogram.FloatHistogram{
		Schema: histogram.CustomBucketsSchema, CounterResetHint: histogram.NotCounterReset,
		Count: 2, ZeroCount: negativeZero, ZeroThreshold: negativeZero, Sum: negativeZero,
		PositiveSpans: []histogram.Span{{Length: 2}}, PositiveBuckets: []float64{2, negativeZero},
		CustomValues: []float64{-2, 4},
	}
	wantCustom := histogramwire.Histogram{Timestamp: -500, Float: custom}
	wire, err := (&histogramwire.Histogram{Float: custom}).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	hist := protowire.AppendBytes([]byte{0x12}, wire)
	hist = protowire.AppendVarint(append(hist, 0x18), uint64(wantCustom.Timestamp))
	float := protowire.AppendFixed64([]byte{0x11}, value.StaleNaN)
	rows := protowire.AppendBytes([]byte{0x0a}, float)
	rows = protowire.AppendBytes(append(rows, 0x12), hist)
	got, err = decodeQueryProtobuf(protowire.AppendBytes([]byte{0x08, 0x01, 0x2a}, rows))
	if err != nil || len(got) != 2 || math.Float64bits(got[0].F) != value.StaleNaN ||
		!wantCustom.Equal(histogramwire.Histogram{Timestamp: got[1].T, Float: got[1].H}) {
		t.Fatalf("mixed vector = %v, %v", got, err)
	}
	got, err = decodeQueryProtobuf(queryHex(t, "08012a0412021200"))
	if err != nil || len(got) != 1 || !(histogramwire.Histogram{Float: new(histogram.FloatHistogram)}).Equal(histogramwire.Histogram{Float: got[0].H}) {
		t.Fatalf("zero-count histogram = %v, %v", got, err)
	}
}

func TestRejectInvalidQueryProtobuf(t *testing.T) {
	for name, wire := range map[string]string{
		"truncated":               "08012a03",
		"no success":              "2a00",
		"error":                   "08021a056572726f72",
		"matrix":                  "08013a00",
		"two results":             "08012a003200",
		"wrong wire type":         "08012800",
		"incomplete label pairs":  "08012a050a030a0178",
		"missing histogram":       "08012a021200",
		"integer count histogram": "08012a06120412020801",
	} {
		t.Run(name, func(t *testing.T) {
			if result, err := decodeQueryProtobuf(queryHex(t, wire)); err == nil || result != nil {
				t.Fatalf("accepted malformed result %v, %v", result, err)
			}
		})
	}
}

func TestQueryFormatProbe(t *testing.T) {
	const probe = "vector(-1 / Inf)"
	for _, tc := range []struct {
		name, format         string
		probeBody, probeType string
		probeCode            int
		typed                bool
	}{
		{name: "default JSON"},
		{name: "protobuf", format: "protobuf", probeBody: "08012a0b0a09110000000000000080", probeType: queryProtobufMediaType, typed: true},
		{name: "JSON fallback", format: "protobuf", probeType: "application/json"},
		{name: "unsupported fallback", format: "protobuf", probeType: "application/json", probeCode: http.StatusNotAcceptable},
		{name: "lossy producer fallback", format: "protobuf", probeBody: "08012a020a00", probeType: queryProtobufMediaType},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var log bytes.Buffer
			var requests []string
			endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.Header.Get("X-Scope-OrgID") != testTenant {
					t.Errorf("request = %s, %v", r.Method, r.Header)
				}
				expr, accept := r.FormValue("query"), r.Header.Get("Accept")
				requests = append(requests, expr)
				if expr == probe {
					if !strings.HasPrefix(accept, queryProtobufMediaType) || !strings.Contains(accept, "application/json;q=") {
						t.Errorf("probe Accept = %q", accept)
					}
					w.Header().Set("Content-Type", tc.probeType)
					if tc.probeCode != 0 {
						w.WriteHeader(tc.probeCode)
					}
					_, _ = w.Write(queryHex(t, tc.probeBody))
					return
				}
				if got := r.FormValue("time"); got != "1969-12-31T23:59:59.5Z" {
					t.Errorf("query time = %q", got)
				}
				if tc.typed {
					if accept != queryProtobufMediaType {
						t.Errorf("typed Accept = %q", accept)
					}
					w.Header().Set("Content-Type", queryProtobufMediaType+"; version=1")
					_, _ = w.Write(queryHex(t, "0801320c09555555555555d53f10e807"))
				} else {
					if accept != "application/json" {
						t.Errorf("JSON Accept = %q", accept)
					}
					fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"job":"x"},"value":[1,"0.3333333333333333"]}]}}`)
				}
			}))
			defer endpoint.Close()
			query, err := queryThrough(t.Context(), endpoint.URL, Options{
				Tenant: testTenant, Timeout: time.Second, QueryResultFormat: tc.format,
				Logger: slog.New(slog.NewTextHandler(&log, nil)),
			})
			if err != nil {
				t.Fatal(err)
			}
			got, err := query(t.Context(), "original_expr", time.UnixMilli(-500))
			if err != nil || len(got) != 1 || got[0].T != 1000 || math.Float64bits(got[0].F) != 0x3fd5555555555555 {
				t.Fatalf("query = %v, %v", got, err)
			}
			endpoint.Close() // Wait for request handlers before inspecting their log.
			want := "original_expr"
			if tc.format == "protobuf" {
				want = probe + "|" + want
			}
			if strings.Join(requests, "|") != want {
				t.Errorf("requests = %v, want %q", requests, want)
			}
			if fallback := strings.Contains(log.String(), "falling back to JSON"); fallback != (tc.format == "protobuf" && !tc.typed) {
				t.Errorf("capability log = %q", log.String())
			}
		})
	}
}

func TestRejectHistogramJSON(t *testing.T) {
	for _, jsonRow := range []string{
		`{"metric":{"__name__":"h"},"histogram":[1,{"count":"1"}]}`,
		`{"metric":{"__name__":"h"},"value":[1,"1"],"histogram":[1,{"count":"1"}]}`,
	} {
		body := `{"status":"success","data":{"resultType":"vector","result":[` + jsonRow + `]}}`
		if got, err := decodeQuery(strings.NewReader(body)); got != nil || err == nil || !strings.Contains(err.Error(), "native histograms require protobuf") {
			t.Fatalf("JSON histogram = %v, %v", got, err)
		}
	}
	// The zero-value labels on a scalar or unlabelled sample are equivalent.
	got, err := decodeQueryProtobuf(queryHex(t, "08013200"))
	if err != nil || len(got) != 1 || !labels.Equal(got[0].Metric, labels.EmptyLabels()) {
		t.Fatalf("unlabelled zero scalar = %v, %v", got, err)
	}
}
