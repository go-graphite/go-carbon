package cache

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/points"
)

// Run with -benchtime=4096x to visit every batch once and preserve the hit mix.
func BenchmarkCachePointBatch(b *testing.B) {
	for _, mixed := range []bool{false, true} {
		name := "resident"
		if mixed {
			name = "half-new"
		}
		b.Run(name, func(b *testing.B) {
			const batchCount = 4096
			c := New()
			c.SetMaxSize(0)
			c.SetBloomSize(batchCount * lookupBatchSize)
			c.SetNewMetricsChan(make(chan string, 1))
			c.SetMetricExists(func(string) bool { return true })
			c.SetThrottleWithHash(func(*points.Points, bool, uint64, *any) bool { return false })
			if err := c.SetWriteoutBatching(960, 960*time.Second); err != nil {
				b.Fatal(err)
			}
			names := make([][lookupBatchSize][]byte, batchCount)
			for i := range batchCount * lookupBatchSize {
				// Visit the resident set in a different order from insertion.
				index := i * 15485863 % (batchCount * lookupBatchSize)
				name := []byte(fmt.Sprintf("stats.region-01.service-01234.instance-%08x.request.integration.backend.production.duration_seconds", i))
				names[index/lookupBatchSize][index%lookupBatchSize] = name
				if !mixed || index%2 == 0 {
					c.AddPoint(name, 1, 1790000000)
				}
			}
			c.EnableInputLog()
			var data [lookupBatchSize]points.Point
			for i := range data {
				data[i] = points.Point{Value: 17.25, Timestamp: 1790001000 + int64(i)}
			}
			var next atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			start := compactCPUTime()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					i := (next.Add(1) - 1) % batchCount
					c.AddPointBatch(names[i][:], data[:])
				}
			})
			cpu := compactCPUTime() - start
			b.StopTimer()
			if start != 0 && cpu > 0 {
				b.ReportMetric(float64(cpu)/float64(b.N), "cpu-ns/op")
			}
		})
	}
}
