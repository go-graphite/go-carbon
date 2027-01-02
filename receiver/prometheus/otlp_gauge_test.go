package prometheus

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/google/go-cmp/cmp"
	"github.com/prometheus/otlptranslator"
	"go.opentelemetry.io/collector/pdata/pcommon"

	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
)

func compareOTLPReceivers(t *testing.T, body []byte, contentType, encoding string, opts OTLPOptions) {
	t.Helper()
	run := func(reference bool) (*httptest.ResponseRecorder, otlpRecordingSink) {
		rcv, _ := otlpReceiver(t, opts)
		rcv.now = func() time.Time { return time.Unix(1_800_000_000, 0) }
		rcv.exemplars = true
		if reference {
			rcv.settings.decodeGauges = false
		}
		rcv.settings.maxSize = 4 << 20
		req := httptest.NewRequest(http.MethodPost, "/otlp/v1/metrics", bytes.NewReader(body))
		req.Header.Set(TenantHeader, "tenant")
		req.Header.Set("Content-Type", contentType)
		req.Header.Set("Content-Encoding", encoding)
		res := httptest.NewRecorder()
		rcv.serveOTLP(res, req)
		return res, rcv.sink
	}
	want, ref := run(true)
	got, fast := run(false)
	if got.Code != want.Code || !bytes.Equal(got.Body.Bytes(), want.Body.Bytes()) {
		t.Fatalf("HTTP status and body differ: reference %d %q, candidate %d %q",
			want.Code, want.Body.Bytes(), got.Code, got.Body.Bytes())
	}
	if diff := cmp.Diff(want.Header(), got.Header()); diff != "" {
		t.Fatalf("headers differ (-reference +candidate):\n%s", diff)
	}
	sameBits := cmp.Comparer(func(a, b float64) bool { return math.Float64bits(a) == math.Float64bits(b) })
	// LateSamples keeps its encoded deltas unexported; equal encodings are
	// equal late arrivals.
	sameLate := cmp.Comparer(func(a, b prom.LateSamples) bool { return bytes.Equal(a.Encoded(), b.Encoded()) })
	if diff := cmp.Diff(ref.stored, fast.stored, sameBits, sameLate); diff != "" {
		t.Fatalf("typed samples differ (-reference +candidate):\n%s", diff)
	}
	if diff := cmp.Diff(ref.aux, fast.aux, sameBits); diff != "" {
		t.Fatalf("metadata or exemplars differ (-reference +candidate):\n%s", diff)
	}
}

func TestOTLPGaugeDifferential(t *testing.T) {
	gauge := otlpFixture(t, "gauge")
	res := gauge.Metrics().ResourceMetrics().At(0)
	res.Resource().Attributes().PutStr("service.name", "collector")
	res.Resource().Attributes().PutStr("service.namespace", "namespace")
	res.Resource().Attributes().PutStr("service.instance.id", "réplica")
	metrics := res.ScopeMetrics().At(0).Metrics()
	metrics.At(0).SetDescription("Observed load")
	dps := metrics.At(0).Gauge().DataPoints()
	point := dps.At(0)
	point.SetDoubleValue(math.Float64frombits(0x7ff8000000000042))
	point.Attributes().PutStr("route.instance", "example")
	for i, bits := range []uint64{0x8000000000000000, 0x7ff0000000000000} {
		next := dps.AppendEmpty()
		point.CopyTo(next)
		next.SetTimestamp(point.Timestamp() + pcommon.Timestamp(i+1)*1_000_000)
		next.SetDoubleValue(math.Float64frombits(bits))
	}
	stale := dps.AppendEmpty()
	point.CopyTo(stale)
	stale.SetFlags(pmetric.DefaultDataPointFlags.WithNoRecordedValue(true))
	stale.SetTimestamp(point.Timestamp() + 3_000_000)
	intPoint := dps.AppendEmpty()
	point.CopyTo(intPoint)
	intPoint.SetIntValue(-13)
	intPoint.SetTimestamp(point.Timestamp() + 4_000_000)
	metrics.At(0).CopyTo(metrics.AppendEmpty())

	opts, err := (OTLPOptions{}).settings(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	gaugeBody, err := gauge.MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := decodeOTLPGauges(context.Background(), gaugeBody, opts); !ok {
		t.Fatal("expected the gauge request to use the direct decoder")
	}
	cases := map[string]pmetricotlp.ExportRequest{"gauges": gauge}
	for _, name := range []string{"resource", "counter-cumulative", "counter-delta", "counter-unspecified",
		"histogram-cumulative", "histogram-delta", "histogram-unspecified",
		"exponential-cumulative", "exponential-delta", "summary"} {
		cases[name] = otlpFixture(t, name)
	}
	counter := cases["counter-cumulative"]
	m := counter.Metrics().ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0)
	pt := m.Sum().DataPoints().At(0)
	e := pt.Exemplars().AppendEmpty()
	e.SetTimestamp(pt.Timestamp())
	e.SetDoubleValue(-1.25)
	e.FilteredAttributes().PutStr("trace", "trace-id")
	mixed := pmetricotlp.NewExportRequest()
	res.CopyTo(mixed.Metrics().ResourceMetrics().AppendEmpty())
	counter.Metrics().ResourceMetrics().At(0).CopyTo(mixed.Metrics().ResourceMetrics().AppendEmpty())
	cases["gauges-before-unsupported-metric"] = mixed

	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			data, err := req.MarshalProto()
			if err != nil {
				t.Fatal(err)
			}
			for _, strategy := range []otlptranslator.TranslationStrategyOption{
				otlptranslator.UnderscoreEscapingWithoutSuffixes,
				otlptranslator.UnderscoreEscapingWithSuffixes,
				otlptranslator.NoUTF8EscapingWithSuffixes,
				otlptranslator.NoTranslation,
			} {
				compareOTLPReceivers(t, data, otlpProtobuf, "", OTLPOptions{TranslationStrategy: string(strategy)})
			}
		})
	}
	for _, encoding := range []string{"gzip", "lz4", "zstd"} {
		compareOTLPReceivers(t, compressOTLP(t, gaugeBody, encoding), otlpProtobuf, encoding, OTLPOptions{})
	}
	for end := 0; end < len(gaugeBody); end++ {
		compareOTLPReceivers(t, gaugeBody[:end], otlpProtobuf, "", OTLPOptions{})
	}
}

func TestOTLPRecordedGaugeDifferential(t *testing.T) {
	pack := os.Getenv("OTLP_RECORDED_PACK")
	if pack == "" {
		t.Skip("set OTLP_RECORDED_PACK to the prepared recording on the replay host")
	}
	f, err := os.Open(pack)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	settings, err := (OTLPOptions{}).settings(4 << 20)
	if err != nil {
		t.Fatal(err)
	}
	var header [8]byte
	for i := range 12 {
		if _, err := io.ReadFull(f, header[:]); err != nil {
			t.Fatal(err)
		}
		size := binary.LittleEndian.Uint32(header[:4])
		if size == 0 || size > 4<<20 {
			t.Fatalf("invalid record size %d", size)
		}
		body := make([]byte, size)
		if _, err := io.ReadFull(f, body); err != nil {
			t.Fatal(err)
		}
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			if _, ok := decodeOTLPGauges(context.Background(), body, settings); !ok {
				t.Fatal("expected the recorded request to use the direct decoder")
			}
			compareOTLPReceivers(t, body, otlpProtobuf, "", OTLPOptions{})
		})
	}
}

// spec: The direct OTLP gauge decoder handles 2 points with 4 configured resource promotions without falling back to the generic converter.
func TestPerfOTLPGaugeResourcePromotionDifferential(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mutate  func(pmetric.ResourceMetrics)
		keepIDs bool
		scope   bool
		fast    bool
	}{
		{name: "identifying only", fast: true},
		{name: "promoted and unpromoted", mutate: func(r pmetric.ResourceMetrics) {
			r.Resource().Attributes().PutStr("service.version", "42")
			r.Resource().Attributes().PutStr("example.service", "payments")
			r.Resource().Attributes().PutStr("not.promoted", "target only")
			dps := r.ScopeMetrics().At(0).Metrics().At(0).Gauge().DataPoints()
			first := dps.At(0)
			second := dps.AppendEmpty()
			first.CopyTo(second)
			second.SetTimestamp(first.Timestamp() + 1_000_001)
			second.SetDoubleValue(7)
		}, keepIDs: true, fast: true},
		{name: "datapoint overrides promoted label", mutate: func(r pmetric.ResourceMetrics) {
			r.ScopeMetrics().At(0).Metrics().At(0).Gauge().DataPoints().At(0).
				Attributes().PutStr("service_instance_id", "datapoint")
		}},
		{name: "normalized resource collision", mutate: func(r pmetric.ResourceMetrics) {
			r.Resource().Attributes().PutStr("example.service", "a")
			r.Resource().Attributes().PutStr("example_service", "b")
		}},
		{name: "typed resource attribute", mutate: func(r pmetric.ResourceMetrics) {
			r.Resource().Attributes().PutInt("service.version", 42)
		}},
		{name: "long target info interval", mutate: func(r pmetric.ResourceMetrics) {
			r.Resource().Attributes().PutStr("service.version", "42")
			dps := r.ScopeMetrics().At(0).Metrics().At(0).Gauge().DataPoints()
			first := dps.At(0)
			second := dps.AppendEmpty()
			first.CopyTo(second)
			second.SetTimestamp(first.Timestamp() + pcommon.Timestamp(5*time.Minute))
		}},
		{name: "gauge with explicit start", mutate: func(r pmetric.ResourceMetrics) {
			pt := r.ScopeMetrics().At(0).Metrics().At(0).Gauge().DataPoints().At(0)
			pt.SetStartTimestamp(pt.Timestamp() - pcommon.Timestamp(time.Minute))
		}},
		{name: "scope promotion", scope: true, mutate: func(r pmetric.ResourceMetrics) {
			scope := r.ScopeMetrics().At(0).Scope()
			scope.SetName("instrumentation")
			scope.Attributes().PutStr("test", "scope")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := otlpFixture(t, "gauge")
			r := req.Metrics().ResourceMetrics().At(0)
			r.Resource().Attributes().PutStr("service.name", "collector")
			r.Resource().Attributes().PutStr("service.namespace", "namespace")
			r.Resource().Attributes().PutStr("service.instance.id", "réplica")
			if tc.mutate != nil {
				tc.mutate(r)
			}
			body, err := req.MarshalProto()
			if err != nil {
				t.Fatal(err)
			}
			opts := OTLPOptions{
				CreatedTimestampZeroIngestionEnabled: true,
				PromoteResourceAttributes:            []string{"service.namespace", "service.instance.id", "service.version", "example.service"},
				KeepIdentifyingResourceAttributes:    tc.keepIDs,
				PromoteScopeMetadata:                 tc.scope,
			}
			settings, err := opts.settings(1 << 20)
			if err != nil {
				t.Fatal(err)
			}
			if settings.decodeGauges {
				_, fast := decodeOTLPGauges(context.Background(), body, settings)
				if fast != tc.fast {
					t.Fatalf("direct decode = %t, want %t", fast, tc.fast)
				}
			} else if !tc.scope {
				t.Fatal("enabled resource promotion or created timestamps disabled gauge decoding")
			}
			compareOTLPReceivers(t, body, otlpProtobuf, "", opts)
		})
	}
}
