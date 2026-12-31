package cache

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"
)

func BenchmarkMakeQueuePlan(b *testing.B) {
	for _, phased := range []bool{true, false} {
		b.Run(fmt.Sprintf("phase=%v", phased), func(b *testing.B) {
			const metrics = 512 << 10
			const period = 960 * time.Second
			const threshold = 960
			c := New()
			c.SetMaxSize(0)
			if err := c.SetWriteoutBatching(threshold, period); err != nil {
				b.Fatal(err)
			}
			if err := c.SetWriteoutSpread(.25); err != nil {
				b.Fatal(err)
			}
			c.SetWriteoutPacing(phased)

			// Fix the wall phase across runs while retaining a monotonic clock,
			// as for live arrivals.
			now := time.Now()
			now = now.Add(time.Unix(1798492320, 0).Sub(now))
			rng := rand.New(rand.NewPCG(42, 137))
			for i := range metrics {
				name := fmt.Sprintf("services.namespace-%04d.host-%08d.component.requests.value", i%1000, i)
				it := newItem(name, 0)
				it.firstArrival = now.Add(-time.Duration(rng.Int64N(int64(period) / 10)))
				// Only the count is used by the scan. Use a mostly deferred
				// population without spending fixture time encoding points.
				it.compact.n = 1 + rng.IntN(threshold/2)
				if i%64 == 0 {
					it.compact.n = threshold
				}
				shard := c.GetShard(name)
				shard.items.set(name, it)
			}
			for _, shard := range c.data {
				shard.metrics.Store(int32(shard.items.len()))
			}
			want, deadline := c.makeQueueAt(now)
			// Check the fixture actually contains both kinds of work.
			if len(want) < metrics/64 || len(want) >= metrics || deadline.IsZero() {
				b.Fatalf("expected ready and deferred metrics, got %d ready and %v next", len(want), deadline)
			}
			ready := len(want)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				// Model updates invalidating summaries throughout the table.
				// Warm reusable scratch and avoid timing fixture rewrites.
				for _, shard := range c.data {
					shard.items.deadlines.settings = nil
				}
				q, next := c.makeQueueAt(now)
				if len(q) != ready || next != deadline {
					b.Fatal("unstable queue plan")
				}
			}
		})
	}
}
