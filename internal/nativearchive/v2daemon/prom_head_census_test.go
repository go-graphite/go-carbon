package v2daemon

import (
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
)

func TestPromHeadCensusCompactionAndLateSeriesRecovery(t *testing.T) {
	limits, err := prom.NewWriteLimitPolicy(prom.WriteLimits{MaxSeriesPerUser: 3}, "")
	if err != nil {
		t.Fatal(err)
	}
	cfg := PrometheusConfig{
		Path: t.TempDir(), Limits: limits, SealInterval: time.Hour,
		OutOfOrderWindow: 6 * time.Hour,
	}
	open := func() *PrometheusStore {
		t.Helper()
		p, err := OpenPrometheusStore(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })
		return p
	}
	p := open()
	tenant := "tenant"
	const hour = promHeadHalfBlockMS
	const start = 10*hour + hour/3
	write := func(name string, timestamp int64, wantError string, typed bool) {
		t.Helper()
		series := prom.WriteSeries{Name: string(prom.AppendValidatedName(nil, tenant, name, nil))}
		if typed {
			series.Samples = []prom.SelectSample{{Timestamp: timestamp, Value: 1}}
		} else {
			series.Data = []points.Point{{Timestamp: timestamp, Value: 1}}
		}
		rejected, err := p.AppendPrometheus(t.Context(), tenant, []prom.WriteSeries{series})
		if err != nil || wantError == "" && rejected != nil ||
			wantError != "" && (rejected == nil || !strings.Contains(rejected.Error(), wantError)) {
			t.Fatalf("write %s: reject=%v, err=%v, wanted %q", name, rejected, err, wantError)
		}
	}
	stats := func(head, active, compacted int) {
		t.Helper()
		s, err := p.ReadPromUserStats(t.Context(), tenant)
		if err != nil || s.NumSeries != uint64(head) {
			t.Fatalf("head=%d, err=%v, wanted %d", s.NumSeries, err, head)
		}
		count, cut := 0, 0
		err = p.ReadPromCardinality(t.Context(), tenant, publicprom.CardinalityActive, func(row publicprom.CardinalitySeries) error {
			count++
			if row.Compacted {
				cut++
			}
			return nil
		})
		if err != nil || count != active || cut != compacted {
			t.Fatalf("active=%d, compacted=%d, err=%v, wanted %d/%d", count, cut, err, active, compacted)
		}
	}
	write("old", start, "", false)
	write("bridge", start+1, "", false)
	write("bridge", start+3*hour, "", false)
	stats(2, 2, 0)
	write("bridge", start+3*hour+1, "", false)
	stats(1, 2, 1)
	edge := start - 3*hour + 1
	write("too_old", edge-1, "err-mimir-sample-timestamp-too-old", false)
	write("late", edge, "", true)
	stats(3, 3, 1)
	write("new", start+3*hour+1, "err-mimir-max-series-per-user", false)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p = open()
	stats(3, 0, 0)
	write("bridge", start+7*hour, "", false)
	stats(1, 1, 0)
	write("new", start+7*hour, "", true)
	stats(2, 2, 0)
}

func TestPromHeadCensusCountsOTLPWithoutApplyingRemoteWriteLimits(t *testing.T) {
	limits, err := prom.NewWriteLimitPolicy(prom.WriteLimits{MaxSeriesPerUser: 1}, "")
	if err != nil {
		t.Fatal(err)
	}
	p, err := OpenPrometheusStore(t.Context(), PrometheusConfig{Path: t.TempDir(), Limits: limits})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	const tenant = "tenant"
	now := time.Now()
	batch := func(name string) []prom.WriteSeries {
		return []prom.WriteSeries{{
			Name: string(prom.AppendValidatedName(nil, tenant, name, nil)),
			Data: []points.Point{{Timestamp: now.UnixMilli(), Value: 1}},
		}}
	}
	for _, name := range []string{"one", "two"} {
		if reject, err := p.AppendPrometheusOTLP(t.Context(), tenant, batch(name), publicprom.AuxiliaryBatch{}, now); reject != nil || err != nil {
			t.Fatalf("OTLP %s: reject=%v, err=%v", name, reject, err)
		}
	}
	reject, err := p.AppendPrometheus(t.Context(), tenant, batch("three"))
	if err != nil || reject == nil || !strings.Contains(reject.Error(), "err-mimir-max-series-per-user") {
		t.Fatalf("remote write: reject=%v, err=%v", reject, err)
	}
}
