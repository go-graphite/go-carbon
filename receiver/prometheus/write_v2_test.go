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
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"
	"google.golang.org/protobuf/encoding/protowire"
)

type typedAppender struct {
	appendFunc
	appendTyped func(context.Context, string, []prom.WriteSeries, publicprom.AuxiliaryBatch, time.Time) (error, error)
}

func (a typedAppender) AppendPrometheusTyped(ctx context.Context, tenant string, rows []prom.WriteSeries, aux publicprom.AuxiliaryBatch, now time.Time) (error, error) {
	return a.appendTyped(ctx, tenant, rows, aux, now)
}

func TestRemoteWriteV2(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)
	ts := now.UnixMilli()
	bits := uint64(0x7ff0000000000002)
	rcv, err := New(Options{Listen: "127.0.0.1:0", MaxExemplars: 10}, typedAppender{
		appendFunc: func(_ context.Context, _ string, rows []prom.WriteSeries) (error, error) {
			t.Errorf("unexpected scalar-only append: %v", rows)
			return nil, nil
		},
		appendTyped: func(_ context.Context, tenant string, rows []prom.WriteSeries, aux publicprom.AuxiliaryBatch, arrival time.Time) (error, error) {
			if tenant != "one" || !arrival.Equal(now) || len(rows) != 1 || rows[0].Created != ts-3 || len(rows[0].Samples) != 4 {
				t.Fatalf("unexpected append: tenant=%s series=%+v arrival=%s", tenant, rows, arrival)
			}
			s := rows[0].Samples
			if math.Float64bits(s[0].Value) != 0 || math.Float64bits(s[1].Value) != bits {
				t.Fatalf("float bits %x %x", math.Float64bits(s[0].Value), math.Float64bits(s[1].Value))
			}
			if h := s[2].Histogram.Int; h.Count != 3 || h.PositiveBuckets[1] != -1 || h.CounterResetHint != 1 {
				t.Fatalf("integer histogram: %+v", h)
			}
			if h := s[3].Histogram.Float; h.Count != 1.5 || h.PositiveBuckets[0] != 1.5 {
				t.Fatalf("float histogram: %+v", h)
			}
			if len(aux.Metadata) != 1 || aux.Metadata[0].Help != "duration help" || aux.Metadata[0].Unit != "seconds" ||
				len(aux.Series) != 1 || len(aux.Series[0].Exemplars) != 1 || aux.Series[0].Exemplars[0].Labels[0].Value != "0123" {
				t.Fatalf("auxiliary data: %+v", aux)
			}
			return nil, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rcv.Stop)
	rcv.now = func() time.Time { return now }
	signedZero := protowire.AppendTag(nil, 1, protowire.Fixed64Type)
	signedZero = protowire.AppendFixed64(signedZero, 1<<63)
	created := protowire.AppendTag(nil, 6, protowire.VarintType)
	created = protowire.AppendVarint(created, uint64(ts-3))
	req := writev2.Request{
		Symbols: []string{"", "__name__", "duration", "duration help", "seconds", "trace_id", "0123", "instance"},
		Timeseries: []writev2.TimeSeries{{
			LabelsRefs: []uint32{1, 2},
			Metadata:   writev2.Metadata{Type: writev2.Metadata_METRIC_TYPE_HISTOGRAM, HelpRef: 3, UnitRef: 4},
			Exemplars:  []writev2.Exemplar{{LabelsRefs: []uint32{5, 6}, Timestamp: ts, Value: 1}},
			Samples:    []writev2.Sample{{Timestamp: ts - 2, XXX_unrecognized: signedZero}, {Timestamp: ts - 1, Value: math.Float64frombits(bits)}},
			Histograms: []writev2.Histogram{{
				Count: &writev2.Histogram_CountInt{CountInt: 3}, Timestamp: ts, ResetHint: writev2.Histogram_RESET_HINT_YES,
				PositiveSpans: []writev2.BucketSpan{{Length: 2}}, PositiveDeltas: []int64{2, -1}, Sum: 1,
			}, {
				Count: &writev2.Histogram_CountFloat{CountFloat: 1.5}, Timestamp: ts + 1, ResetHint: writev2.Histogram_RESET_HINT_GAUGE,
				PositiveSpans: []writev2.BucketSpan{{Length: 1}}, PositiveCounts: []float64{1.5}, Sum: 1,
			}},
			XXX_unrecognized: created,
		}},
	}
	marshal := func(req writev2.Request) []byte {
		t.Helper()
		raw, err := req.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	do := func(contentType string, raw []byte) *httptest.ResponseRecorder {
		t.Helper()
		r := writeRequest("one", "", snappy.Encode(nil, raw))
		r.Header.Set("Content-Type", contentType)
		r.Header.Set("X-Prometheus-Remote-Write-Version", "999.0.0")
		out := httptest.NewRecorder()
		rcv.ServeHTTP(out, r)
		return out
	}
	const contentType = "application/x-protobuf;proto=" + writeV2Proto
	out := do(contentType, marshal(req))
	if out.Code != http.StatusOK || out.Body.Len() != 0 ||
		out.Header().Get("X-Prometheus-Remote-Write-Samples-Written") != "2" ||
		out.Header().Get("X-Prometheus-Remote-Write-Histograms-Written") != "2" ||
		out.Header().Get("X-Prometheus-Remote-Write-Exemplars-Written") != "1" {
		t.Fatalf("valid write: %d %q %v", out.Code, out.Body, out.Header())
	}
	for _, tc := range []struct {
		name, contentType string
		raw               []byte
		want              string
	}{
		{"unknown protocol", "application/x-protobuf;proto=future", []byte{0x22, 0x7f},
			"got application/x-protobuf;proto=future content type; expected prometheus.WriteRequest or io.prometheus.write.v2.Request\n" +
				"proto: Remote Write 2.0 field Symbols in non-Remote Write 2.0 message\n"},
		{"mixed envelopes after metadata", "application/x-protobuf;proto=prometheus.WriteRequest", []byte{0x1a, 0, 0x2a, 0},
			"proto: Remote Write 2.0 field Timeseries in non-Remote Write 2.0 message\n"},
		{"malformed", contentType, []byte{0x22, 0x7f}, "unexpected EOF\n"},
		{"wrong envelope", contentType, []byte{0xa, 0}, "proto: Remote Write 1.0 field Timeseries in non-Remote Write 1.0 message\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := do(tc.contentType, tc.raw)
			if out.Code != http.StatusBadRequest || out.Body.String() != tc.want {
				t.Fatalf("got %d %q, want 400 %q", out.Code, out.Body, tc.want)
			}
		})
	}
	req.Timeseries = append(req.Timeseries, writev2.TimeSeries{
		LabelsRefs: []uint32{7, 6}, Samples: []writev2.Sample{{Timestamp: ts}},
	})
	if out := do(contentType, marshal(req)); out.Code != http.StatusBadRequest ||
		out.Header().Get("X-Prometheus-Remote-Write-Samples-Written") != "3" {
		t.Fatalf("partial write: %d %q %v", out.Code, out.Body, out.Header())
	}
}
