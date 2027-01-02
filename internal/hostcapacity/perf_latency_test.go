package hostcapacity

import (
	"testing"
	"time"
)

// spec: Series fetch latency quantizes a 66-millisecond sample with no more than 12.5% rounding error.
func TestPerfFetchLatencyBuckets(t *testing.T) {
	const sample = 66 * time.Millisecond
	var latency Latency
	before := latency.Snapshot()
	latency.Observe(sample)
	p99, count := latency.Snapshot().P99Since(before)
	if count != 1 || p99 < sample || p99 > sample*9/8 {
		t.Fatalf("reported latency %s for %d observations, want [%s, %s] for 1 observation", p99, count, sample, sample*9/8)
	}
}
