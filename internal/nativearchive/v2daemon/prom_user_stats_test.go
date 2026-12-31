package v2daemon

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
)

func checkPromUserStatsRates(t *testing.T, p *PrometheusStore, tenant string, total, api, rule float64) {
	t.Helper()
	stats, err := p.ReadPromUserStats(t.Context(), tenant)
	if err != nil {
		t.Fatal(err)
	}
	if *stats.IngestionRate != total || *stats.APIIngestionRate != api || *stats.RuleIngestionRate != rule {
		t.Fatalf("rates = %g/%g/%g, want %g/%g/%g (total/API/rule)",
			*stats.IngestionRate, *stats.APIIngestionRate, *stats.RuleIngestionRate, total, api, rule)
	}
}

func TestPrometheusUserStatsRateWindows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const tenant = "tenant"
		p := &PrometheusStore{rateStart: time.Now(), rates: make(map[string]promTenantIngestionRates)}
		time.Sleep(2 * promRatePeriod)
		p.recordPromIngestion(tenant, time.Now(), 35*15, false)
		checkPromUserStatsRates(t, p, tenant, 0, 0, 0)
		time.Sleep(promRatePeriod - time.Nanosecond)
		checkPromUserStatsRates(t, p, tenant, 0, 0, 0)
		time.Sleep(time.Nanosecond)
		checkPromUserStatsRates(t, p, tenant, 35, 35, 0)

		p.recordPromIngestion(tenant, time.Now(), 35*15, false)
		time.Sleep(promRatePeriod)
		checkPromUserStatsRates(t, p, tenant, 35, 35, 0)

		p.recordPromIngestion(tenant, time.Now(), 94*15, false)
		p.recordPromIngestion(tenant, time.Now(), 11*15, true)
		time.Sleep(promRatePeriod)
		// 35 + .2*(94-35) = 46.8 API; .2*11 = 2.2 rule.
		checkPromUserStatsRates(t, p, tenant, 49, 47, 2)

		p.recordPromIngestion(tenant, time.Now(), 94*15, false)
		p.recordPromIngestion(tenant, time.Now(), 11*15, true)
		time.Sleep(promRatePeriod)
		// 56.24 + 3.96 = 60.20 before rounding.
		checkPromUserStatsRates(t, p, tenant, 60, 56, 4)

		p.recordPromIngestion(tenant, time.Now(), 20*15, false)
		p.recordPromIngestion(tenant, time.Now(), 11*15, true)
		time.Sleep(promRatePeriod)
		// 48.992 + 5.368 = 54.36 before rounding.
		checkPromUserStatsRates(t, p, tenant, 54, 49, 5)
		time.Sleep(2 * promRatePeriod)
		// Two idle ticks multiply both averages by .8².
		checkPromUserStatsRates(t, p, tenant, 35, 31, 3)
		checkPromUserStatsRates(t, p, "unknown", 0, 0, 0)
	})
}

func TestPrometheusUserStatsCountsCommittedWindow(t *testing.T) {
	cfg := PrometheusConfig{Path: t.TempDir(), SealInterval: time.Hour}
	synctest.Test(t, func(t *testing.T) {
		const tenant = "tenant"
		open := func() *PrometheusStore {
			t.Helper()
			p, err := OpenPrometheusStore(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Close() })
			return p
		}
		write := func(p *PrometheusStore, received time.Time) {
			t.Helper()
			name := string(prom.AppendValidatedName(nil, tenant, "metric", nil))
			samples := make([]points.Point, 150)
			for i := range samples {
				samples[i] = points.Point{Timestamp: time.Now().UnixMilli() + int64(i), Value: 1}
			}
			if rejected, err := p.AppendPrometheusTyped(t.Context(), tenant, []prom.WriteSeries{{Name: name, Data: samples}}, publicprom.AuxiliaryBatch{}, received); rejected != nil || err != nil {
				t.Fatalf("write rejected=%v err=%v", rejected, err)
			}
		}

		p := open()
		write(p, time.Now())
		time.Sleep(promRatePeriod)
		// The second write arrived just before the tick but only commits
		// after it. The closed window contains the first write only.
		write(p, time.Now().Add(-time.Millisecond))
		checkPromUserStatsRates(t, p, tenant, 10, 10, 0)
		time.Sleep(promRatePeriod)
		checkPromUserStatsRates(t, p, tenant, 10, 10, 0)

		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		p = open()
		checkPromUserStatsRates(t, p, tenant, 0, 0, 0)
		write(p, time.Now())
		time.Sleep(promRatePeriod)
		checkPromUserStatsRates(t, p, tenant, 10, 10, 0)
	})
}
