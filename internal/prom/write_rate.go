package prom

import (
	"fmt"
	"math"
	"time"
)

const rateLimitExplanation = " This limit is applied on the total number of samples, exemplars and metadata received across all distributors (err-mimir-tenant-max-ingestion-rate)."
const rateLimitContact = ", or contact your service administrator."

type WriteRateError struct {
	rate         float64
	burst        int
	items        int
	exceedsBurst bool
}

func (e *WriteRateError) Error() string {
	if e.exceedsBurst {
		return fmt.Sprintf("the request has been rejected because the tenant exceeded the ingestion burst size limit, set to %d, with %d items.", e.burst, e.items) +
			rateLimitExplanation + " To adjust the related per-tenant limit, configure -distributor.ingestion-burst-size" + rateLimitContact
	}
	return fmt.Sprintf("the request has been rejected because the tenant exceeded the ingestion rate limit, set to %v items/s with a maximum allowed burst of %d.", e.rate, e.burst) +
		rateLimitExplanation + " To adjust the related per-tenant limits, configure -distributor.ingestion-rate-limit and -distributor.ingestion-burst-size" + rateLimitContact
}

// WriteBucket is owned by the intake loop. Refresh the tenant's bucket at the
// distributor's ten-second cadence while using current policy in the rate error.
type WriteBucket struct {
	rate      float64
	enabled   bool
	burst     int
	tokens    float64
	last      time.Time
	recheckAt time.Time
}

func (b *WriteBucket) Allow(limits WriteLimits, now time.Time, items int) error {
	rate, burst := 10000.0, 200000 // Mimir defaults when only one rate parameter is set.
	if limits.IngestionRate != nil {
		rate = *limits.IngestionRate
	}
	if limits.IngestionBurstSize != nil {
		burst = *limits.IngestionBurstSize
	}
	enabled := limits.RateLimited()
	if b.last.IsZero() {
		b.rate, b.burst, b.enabled = rate, burst, enabled
		b.tokens = float64(b.burst)
		b.recheckAt = now.Add(10 * time.Second)
	} else {
		if now.Before(b.last) {
			now = b.last
		}
		b.tokens = math.Min(float64(b.burst), b.tokens+max(0, now.Sub(b.last).Seconds())*b.rate)
		if !now.Before(b.recheckAt) {
			b.rate, b.burst, b.enabled = rate, burst, enabled
			b.tokens = min(b.tokens, float64(b.burst))
			b.recheckAt = now.Add(10 * time.Second)
		}
	}
	b.last = now
	if !b.enabled {
		return nil
	}
	if float64(items) > b.tokens {
		if items > b.burst {
			burst = b.burst
		}
		return &WriteRateError{rate: rate, burst: burst, items: items, exceedsBurst: items > b.burst}
	}
	b.tokens -= float64(items)
	return nil
}
