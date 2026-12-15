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
	rates := p.rates
	if rule {
		if p.ruleRates == nil {
			p.ruleRates = make(map[string]promIngestionRate)
		}
		rates = p.ruleRates
	}
	rate, ok := rates[tenant]
	if !ok {
		rate.tick = tick
	}
	rate.advance(tick)
	rate.pending += uint64(count)
	rates[tenant] = rate
}

func (p *PrometheusStore) ReadPromUserStats(ctx context.Context, tenant string) (prom.UserStats, error) {
	p.accountingMu.RLock()
	defer p.accountingMu.RUnlock()
	if p.accountingFailed {
		return prom.UserStats{}, errors.New("Prometheus intake accounting unavailable")
	}
	tick := int64(time.Since(p.rateStart) / promRatePeriod)
	apiRate, ruleRate := p.rates[tenant], p.ruleRates[tenant]
	apiRate.advance(tick)
	ruleRate.advance(tick)
	value, api, rules := math.Round(apiRate.value+ruleRate.value), math.Round(apiRate.value), math.Round(ruleRate.value)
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
