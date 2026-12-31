package v2daemon

import (
	"math"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/prom"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/histogram"
)

func TestPrometheusTypedRecovery(t *testing.T) {
	ctx := t.Context()
	cfg := PrometheusConfig{Path: t.TempDir(), SealInterval: time.Hour, MaxExemplars: 2}
	open := func() *PrometheusStore {
		t.Helper()
		p, err := OpenPrometheusStore(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })
		return p
	}
	p := open()
	const metric = "duration"
	name := string(prom.AppendValidatedName(nil, "one", metric, nil))
	intSample := &histogramwire.Histogram{Timestamp: 2, Int: &histogram.Histogram{
		Count: 3, Sum: math.Copysign(0, -1), PositiveSpans: []histogram.Span{{Length: 2}}, PositiveBuckets: []int64{2, -1},
	}}
	floatSample := &histogramwire.Histogram{Timestamp: 3, Float: &histogram.FloatHistogram{
		CounterResetHint: histogram.GaugeType, Count: 1.5, Sum: 1, PositiveSpans: []histogram.Span{{Length: 1}}, PositiveBuckets: []float64{1.5},
	}}
	metadata := publicprom.MetricMetadata{Type: 3, MetricFamilyName: metric, Help: "sample duration", Unit: "seconds"}
	exemplar := publicprom.Exemplar{Labels: []publicprom.Label{{Name: "trace_id", Value: "0123"}}, Value: 1.25, Timestamp: 2}
	aux := publicprom.AuxiliaryBatch{
		Metadata: []publicprom.MetricMetadata{metadata},
		Series: []publicprom.ExemplarSeries{{
			Labels: []publicprom.Label{{Name: "__name__", Value: metric}}, Exemplars: []publicprom.Exemplar{exemplar},
		}},
	}
	reject, err := p.AppendPrometheusTyped(ctx, "one", []prom.WriteSeries{{Name: name, Created: 1, Samples: []prom.SelectSample{
		{Timestamp: 2, Histogram: intSample}, {Timestamp: 3, Histogram: floatSample},
	}}}, aux, time.Now())
	if reject != nil || err != nil {
		t.Fatalf("typed journal append: reject=%v err=%v", reject, err)
	}
	if _, err := os.Stat(filepath.Join(p.journal, promSequence("request", 1))); err != nil {
		t.Fatalf("ACK without published journal: %v", err)
	}
	check := func(p *PrometheusStore) {
		t.Helper()
		req := prom.SelectRequest{Tenant: "one", Start: 0, End: 3,
			Matchers: []prom.Matcher{{Name: "__name__", Value: metric, Type: "="}}}
		rows, err := p.Reader().Select(ctx, req)
		if err != nil || len(rows) != 1 || len(rows[0].Samples) != 3 {
			t.Fatalf("typed select: %#v %v", rows, err)
		}
		got := rows[0].Samples
		if got[0].Timestamp != 1 || got[0].Histogram == nil || got[0].Histogram.Int == nil ||
			got[0].Histogram.Int.Count != 0 || got[1].Timestamp != 2 || got[1].Histogram == nil ||
			!got[1].Histogram.Int.Equals(intSample.Int) || math.Float64bits(got[1].Histogram.Int.Sum) != 1<<63 ||
			got[2].Timestamp != 3 || got[2].Histogram == nil || !got[2].Histogram.Float.Equals(floatSample.Float) {
			t.Fatalf("typed points: %+v %+v %+v", got[0].Histogram, got[1].Histogram, got[2].Histogram)
		}
		read := publicprom.AuxiliaryRequest{Tenant: "one", Metric: metric, Limit: -1, Start: 0, End: 4,
			Matchers: [][]publicprom.Matcher{{{Name: "__name__", Value: metric, Type: "="}}}}
		md, err := p.ReadPromAuxiliary(ctx, read, true)
		if err != nil || !reflect.DeepEqual(md.Metadata, aux.Metadata) {
			t.Fatalf("metadata %+v, %v", md, err)
		}
		es, err := p.ReadPromAuxiliary(ctx, read, false)
		if err != nil || !reflect.DeepEqual(es.Series, aux.Series) {
			t.Fatalf("exemplars %+v, %v", es, err)
		}
	}
	check(p)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p = open()
	check(p)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(p.parts); err != nil {
		t.Fatal(err)
	}
	check(open())
}
