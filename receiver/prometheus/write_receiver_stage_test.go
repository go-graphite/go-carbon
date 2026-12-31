package prometheus

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestRemoteWriteReceiverStage(t *testing.T) {
	now := time.Unix(10000, 0)
	stale := math.Float64frombits(0x7ff0000000000002)
	point := prompb.Sample{Timestamp: now.UnixMilli(), Value: stale}
	makeSeries := func(metric string, ls ...prompb.Label) prompb.TimeSeries {
		return prompb.TimeSeries{
			Labels:  append(ls, prompb.Label{Name: prom.NameLabel, Value: metric}),
			Samples: []prompb.Sample{point},
		}
	}
	withTimestamp := func(ts int64) prompb.TimeSeries {
		s := makeSeries("metric")
		s.Samples[0].Timestamp = ts
		return s
	}
	withCount := func(metric string, count int) prompb.TimeSeries {
		ls := make([]prompb.Label, 0, count)
		for i := 1; i < count; i++ {
			ls = append(ls, prompb.Label{Name: fmt.Sprintf("label_%03d", i), Value: "é"})
		}
		return makeSeries(metric, ls...)
	}
	valid := makeSeries("metric:sum", prompb.Label{Name: "z", Value: "é.#:%"}, prompb.Label{Name: "empty", Value: ""}, prompb.Label{Name: "a", Value: "ok"})
	ordered := valid
	ordered.Samples = []prompb.Sample{point, {Timestamp: point.Timestamp - 100, Value: math.Copysign(0, -1)}}
	duplicate := makeSeries("metric", prompb.Label{Name: "b", Value: "first"}, prompb.Label{Name: "a", Value: "value"}, prompb.Label{Name: "b", Value: "second"})
	typed := makeSeries("native", prompb.Label{Name: "trace", Value: "a.b"})
	typed.Samples = nil
	typed.Histograms = []prompb.Histogram{{Count: &prompb.Histogram_CountInt{CountInt: 1}, Timestamp: point.Timestamp}}
	typed.Exemplars = []prompb.Exemplar{{Labels: []prompb.Label{{Name: "trace_id", Value: "a"}}, Timestamp: point.Timestamp, Value: 1}}
	badSchema := typed
	badSchema.Histograms = []prompb.Histogram{{Count: &prompb.Histogram_CountInt{CountInt: 1}, Timestamp: point.Timestamp, Schema: 9}}
	large := make([]prompb.TimeSeries, 48)
	for i := range large {
		large[i] = makeSeries(fmt.Sprintf("metric_%03d", i),
			prompb.Label{Name: "a", Value: strings.Repeat("%", 1950)},
			prompb.Label{Name: "b", Value: strings.Repeat(".", 1950)},
			prompb.Label{Name: "c", Value: strings.Repeat("x", 1950)})
	}
	var hugeLabels []prompb.Label
	for i := range 190 {
		hugeLabels = append(hugeLabels, prompb.Label{Name: fmt.Sprintf("label_%03d", i), Value: strings.Repeat("%", 2048)})
	}
	huge := makeSeries("metric_info", hugeLabels...)
	orderedLabel := protowire.AppendString(protowire.AppendTag(nil, 2, protowire.BytesType), "value")
	orderedLabel = protowire.AppendString(protowire.AppendTag(orderedLabel, 1, protowire.BytesType), "z")
	// Unknown large-number field, reversed label field order and a nonminimal
	// top-level series tag must all take the ordinary protobuf path.
	fallback := prompb.WriteRequest{Timeseries: []prompb.TimeSeries{{
		Labels:           []prompb.Label{{Name: prom.NameLabel, Value: "metric"}},
		Samples:          []prompb.Sample{point},
		XXX_unrecognized: protowire.AppendBytes(protowire.AppendTag(nil, 1, protowire.BytesType), orderedLabel),
	}}}
	rawFallback, err := fallback.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	rawFallback = append([]byte{0x8a, 0}, rawFallback[1:]...)
	rawFallback = protowire.AppendVarint(protowire.AppendTag(rawFallback, 31, protowire.VarintType), 1)
	cases := []struct {
		name   string
		series []prompb.TimeSeries
		raw    []byte
	}{
		{name: "escaped-empty-and-unsorted", series: []prompb.TimeSeries{valid, makeSeries("_"), ordered}},
		{name: "large-scalar-and-typed-fallback", series: append(append([]prompb.TimeSeries{}, large...), typed)},
		{name: "large-scalar", series: large},
		{name: "missing-metric", series: []prompb.TimeSeries{makeSeries("")}},
		{name: "invalid-metric", series: []prompb.TimeSeries{makeSeries("café.no")}},
		{name: "invalid-label", series: []prompb.TimeSeries{makeSeries("metric", prompb.Label{Name: "é", Value: "x"})}},
		{name: "label-name-length", series: []prompb.TimeSeries{makeSeries("metric", prompb.Label{Name: strings.Repeat("x", 1025), Value: "x"})}},
		{name: "invalid-value", series: []prompb.TimeSeries{makeSeries("metric", prompb.Label{Name: "x", Value: "\xff"})}},
		{name: "label-value-length", series: []prompb.TimeSeries{makeSeries("metric", prompb.Label{Name: "x", Value: strings.Repeat("a", 2049)})}},
		{name: "label-count-inclusive", series: []prompb.TimeSeries{withCount("metric", 30), withCount("metric_info", 200)}},
		{name: "label-count", series: []prompb.TimeSeries{withCount("metric", 31)}},
		{name: "info-label-count", series: []prompb.TimeSeries{withCount("metric_info", 201)}},
		{name: "duplicate", series: []prompb.TimeSeries{duplicate}},
		{name: "duplicate-metric-invalid-value", series: []prompb.TimeSeries{makeSeries("\xff", prompb.Label{Name: prom.NameLabel, Value: "metric"})}},
		{name: "dropped-empty-duplicate", series: []prompb.TimeSeries{makeSeries("metric", prompb.Label{Name: "b", Value: ""}, prompb.Label{Name: "b", Value: "x"})}},
		{name: "canonical-name-length", series: []prompb.TimeSeries{huge}},
		{name: "future", series: []prompb.TimeSeries{withTimestamp(now.Add(10*time.Minute).UnixMilli() + 1)}},
		{name: "timestamp-bound", series: []prompb.TimeSeries{withTimestamp(math.MinInt64 + dayMS - 1)}},
		{name: "timestamp-endpoints", series: []prompb.TimeSeries{withTimestamp(math.MinInt64 + dayMS), withTimestamp(now.Add(10 * time.Minute).UnixMilli())}},
		{name: "second-series-and-first-error", series: []prompb.TimeSeries{valid, duplicate, makeSeries("café.no"), ordered}},
		{name: "bad-histogram-schema", series: []prompb.TimeSeries{valid, badSchema}},
		{name: "noncanonical-wire", raw: rawFallback},
		{name: "truncated-varint", raw: []byte{0x8a}},
		{name: "truncated-length", raw: []byte{0x0a, 0x7f}},
		{name: "wrong-series-wire-type", raw: []byte{0x08, 0}},
		{name: "wrong-label-wire-type", raw: []byte{0x0a, 4, 0x0a, 2, 0x08, 0}},
	}
	type snapshot struct {
		Name, Body, Sink string
		Status           int
	}
	var snapshots []snapshot
	var batch []prom.WriteSeries
	var auxiliary publicprom.AuxiliaryBatch
	rcv, err := New(Options{Listen: "127.0.0.1:0", MaxExemplars: 10, Limits: receiverStageLimits(t)}, typedAppender{
		appendFunc: func(_ context.Context, _ string, rows []prom.WriteSeries) (error, error) {
			batch = rows
			return nil, nil
		},
		appendTyped: func(_ context.Context, _ string, rows []prom.WriteSeries, aux publicprom.AuxiliaryBatch, _ time.Time) (error, error) {
			batch, auxiliary = rows, aux
			return nil, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rcv.Stop)
	rcv.now = func() time.Time { return now }
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			batch, auxiliary = nil, publicprom.AuxiliaryBatch{}
			var body []byte
			if tc.raw != nil {
				body = snappy.Encode(nil, tc.raw)
			} else {
				body = remoteWrite(t, tc.series...)
			}
			out := httptest.NewRecorder()
			rcv.ServeHTTP(out, writeRequest("org.one", "", body))
			snapshots = append(snapshots, snapshot{tc.name, out.Body.String(), receiverStageFingerprint(t, batch, auxiliary), out.Code})
		})
	}
	got, err := json.MarshalIndent(snapshots, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')
	want, err := os.ReadFile("testdata/receiver-stage.json")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("receiver differs from public master:\n%s", got)
	}
}

func receiverStageFingerprint(t *testing.T, rows []prom.WriteSeries, aux publicprom.AuxiliaryBatch) string {
	t.Helper()
	type sample struct {
		Timestamp int64
		Bits      uint64
	}
	hash := sha256.New()
	encoder := json.NewEncoder(hash)
	for _, row := range rows {
		tenant, labels, err := prom.Parse(row.Name)
		if err != nil {
			t.Fatal(err)
		}
		var data []sample
		for _, p := range row.Data {
			data = append(data, sample{p.Timestamp, math.Float64bits(p.Value)})
		}
		if err := encoder.Encode([]any{row.Name, tenant, labels, data, row.Samples, row.Created, row.Late.Encoded()}); err != nil {
			t.Fatal(err)
		}
	}
	if err := encoder.Encode(aux); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", hash.Sum(nil))
}

func receiverStageLimits(t *testing.T) *prom.WriteLimitPolicy {
	t.Helper()
	limits, err := prom.NewWriteLimitPolicy(prom.WriteLimits{MaxInfoLabelNames: 200}, "")
	if err != nil {
		t.Fatal(err)
	}
	return limits
}
