package v2daemon

import (
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/histogram"
)

func TestPromCardinalityReceiptTimeAndDuplicate(t *testing.T) {
	const tenant = "demo"
	p, err := OpenPrometheusStore(t.Context(), PrometheusConfig{
		Path: t.TempDir(), ActivityTimeout: time.Minute, SealInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	now := time.Now()
	old := now.Add(-time.Hour)
	sample := prom.SelectSample{
		Timestamp: old.UnixMilli(),
		Histogram: &histogramwire.Histogram{Int: &histogram.Histogram{
			Count: 1, PositiveSpans: []histogram.Span{{Length: 1}}, PositiveBuckets: []int64{1},
		}},
	}
	write := func(org string, at time.Time) {
		t.Helper()
		batch := []promwire.WriteSeries{{
			Name:    string(promwire.AppendValidatedName(nil, org, "demo_hist", nil)),
			Samples: []prom.SelectSample{sample},
		}}
		if reject, err := p.AppendPrometheusTyped(t.Context(), org, batch, prom.AuxiliaryBatch{}, at); reject != nil || err != nil {
			t.Fatalf("write: reject=%v, err=%v", reject, err)
		}
	}
	read := func(mode prom.CardinalityMode) []prom.CardinalitySeries {
		t.Helper()
		var rows []prom.CardinalitySeries
		err := p.ReadPromCardinality(t.Context(), tenant, mode, func(row prom.CardinalitySeries) error {
			rows = append(rows, row)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return rows
	}

	write(tenant, old)
	write("other", now)
	if rows := read(prom.CardinalityActive); len(rows) != 0 {
		t.Fatalf("active rows after expiry: %+v", rows)
	}
	if rows := read(prom.CardinalityCombined); len(rows) != 1 || rows[0].Active {
		t.Fatalf("resident rows after expiry: %+v", rows)
	}
	write(tenant, now)
	rows := read(prom.CardinalityActive)
	if len(rows) != 1 || !rows[0].Active || rows[0].Compacted ||
		rows[0].HistogramBuckets == nil || *rows[0].HistogramBuckets != 1 {
		t.Fatalf("duplicate did not revive the native histogram: %+v", rows)
	}
	if stats, err := p.ReadPromUserStats(t.Context(), tenant); err != nil || stats.NumSeries != 1 {
		t.Fatalf("duplicate changed the resident count: %+v, %v", stats, err)
	}
}
