package v2daemon

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/go-graphite/go-carbon/prom"
)

const promRatePeriod = 15 * time.Second

type promIngestionRate struct {
	tick        int64
	pending     uint64
	value       float64
	initialized bool
}

type promTenantIngestionRates struct {
	api  promIngestionRate
	rule promIngestionRate
}

func (r *promIngestionRate) advance(tick int64) {
	if tick <= r.tick {
		return
	}
	instant := float64(r.pending) / promRatePeriod.Seconds()
	if r.initialized {
		r.value += 0.2 * (instant - r.value)
	} else {
		r.value = instant
		r.initialized = true
	}
	if gap := tick - r.tick - 1; gap > 0 {
		r.value *= math.Pow(0.8, float64(gap))
	}
	r.pending = 0
	r.tick = tick
}

func (p *PrometheusStore) recordPromIngestion(tenant string, now time.Time, count int, rule bool) {
	tick := int64(now.Sub(p.rateStart) / promRatePeriod)
	rates, ok := p.rates[tenant]
	if !ok {
		// Both rate windows begin when the tenant starts ingesting. A
		// source with no events still passes through its first tick.
		rates.api.tick = tick
		rates.rule.tick = tick
	}
	rate := &rates.api
	if rule {
		rate = &rates.rule
	}
	rate.advance(tick)
	rate.pending += uint64(count)
	p.rates[tenant] = rates
}

func (p *PrometheusStore) ReadPromUserStats(ctx context.Context, tenant string) (prom.UserStats, error) {
	if err := ctx.Err(); err != nil {
		return prom.UserStats{}, err
	}
	p.accountingMu.RLock()
	defer p.accountingMu.RUnlock()
	if p.accountingFailed {
		return prom.UserStats{}, errors.New("Prometheus intake accounting unavailable")
	}
	tick := int64(time.Since(p.rateStart) / promRatePeriod)
	rates := p.rates[tenant]
	rates.api.advance(tick)
	rates.rule.advance(tick)
	// A single classic Mimir replica rounds the ingester rates at the
	// distributor. The total is formed before rounding either source.
	value, api, rules := math.Round(rates.api.value+rates.rule.value), math.Round(rates.api.value), math.Round(rates.rule.value)
	stats := prom.UserStats{IngestionRate: &value, APIIngestionRate: &api, RuleIngestionRate: &rules}
	prefix := promTenantPrefix(tenant)
	for key, sample := range p.latest.points {
		if err := ctx.Err(); err != nil {
			return prom.UserStats{}, err
		}
		if activityTenantKey(key, prefix, p.latest.names) && p.promHeadContains(tenant, key, sample.Timestamp) {
			stats.NumSeries++
		}
	}
	stats.NumSeries += uint64(p.visitEmptyPromHead(tenant, nil))
	return stats, ctx.Err()
}
