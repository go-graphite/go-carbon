package prometheus

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestRemoteWriteV1TypedFallback(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)
	ts := now.UnixMilli()
	appended := 0
	rcv, err := New(Options{Listen: "127.0.0.1:0", MaxExemplars: 10}, typedAppender{
		appendFunc: func(_ context.Context, _ string, rows []prom.WriteSeries) (error, error) {
			t.Errorf("unexpected scalar-only append: %v", rows)
			return nil, nil
		},
		appendTyped: func(_ context.Context, tenant string, rows []prom.WriteSeries, aux publicprom.AuxiliaryBatch, arrived time.Time) (error, error) {
			appended++
			if tenant != "one" || !arrived.Equal(now) || len(rows) != 2 || len(rows[0].Data) != 1 || len(rows[1].Samples) != 1 {
				t.Fatalf("unexpected append: tenant=%s series=%+v arrival=%s", tenant, rows, arrived)
			}
			if sample := rows[0].Data[0]; sample.Timestamp != ts-1 || math.Float64bits(sample.Value) != 1<<63 {
				t.Fatalf("lost scalar timestamp or bits: %+v", sample)
			}
			if h := rows[1].Samples[0].Histogram.Int; h == nil || h.Count != 3 || len(h.PositiveBuckets) != 2 ||
				h.PositiveBuckets[0] != 2 || h.PositiveBuckets[1] != -1 {
				t.Fatalf("unexpected native histogram: %+v", h)
			}
			if len(aux.Metadata) != 1 || aux.Metadata[0].Help != "duration help" ||
				len(aux.Series) != 1 || len(aux.Series[0].Exemplars) != 1 ||
				len(aux.Series[0].Exemplars[0].Labels) != 1 || aux.Series[0].Exemplars[0].Labels[0].Value != "0123" {
				t.Fatalf("unexpected auxiliary data: %+v", aux)
			}
			return nil, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rcv.Stop)
	rcv.now = func() time.Time { return now }

	negativeZero := protowire.AppendTag(nil, 1, protowire.Fixed64Type)
	negativeZero = protowire.AppendFixed64(negativeZero, 1<<63)
	req := prompb.WriteRequest{
		Timeseries: []prompb.TimeSeries{
			{
				Labels:  []prompb.Label{{Name: "__name__", Value: "scalar"}},
				Samples: []prompb.Sample{{Timestamp: ts - 1, XXX_unrecognized: negativeZero}},
			},
			{
				Labels: []prompb.Label{{Name: "__name__", Value: "duration"}},
				Histograms: []prompb.Histogram{{
					Count: &prompb.Histogram_CountInt{CountInt: 3}, Timestamp: ts,
					PositiveSpans: []prompb.BucketSpan{{Length: 2}}, PositiveDeltas: []int64{2, -1}, Sum: 1,
				}},
				Exemplars: []prompb.Exemplar{{
					Labels: []prompb.Label{{Name: "trace_id", Value: "0123"}}, Timestamp: ts, Value: 1,
				}},
			},
		},
		Metadata: []prompb.MetricMetadata{{
			MetricFamilyName: "duration", Type: prompb.MetricMetadata_HISTOGRAM, Help: "duration help",
		}},
	}
	raw, err := req.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	r := writeRequest("one", "", snappy.Encode(nil, raw))
	r.Header.Set("Content-Type", "application/x-protobuf;proto=prometheus.WriteRequest")
	r.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	out := httptest.NewRecorder()
	rcv.ServeHTTP(out, r)
	if appended != 1 || out.Code != http.StatusOK || out.Body.Len() != 0 ||
		out.Header().Get("X-Prometheus-Remote-Write-Histograms-Written") != "" {
		t.Fatalf("RW1 fallback: %d appends, response %d %q %v", appended, out.Code, out.Body, out.Header())
	}
}
