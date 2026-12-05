package cache

import (
	"fmt"
	"runtime"
	"testing"
)

func BenchmarkStreamDictionaryAliases(b *testing.B) {
	const names = 1 << 17
	for _, aliases := range []bool{false, true} {
		label := "shared"
		if aliases {
			label = "aliases"
		}
		b.Run(label, func(b *testing.B) {
			c := New()
			c.SetMaxSize(0)
			owners := make([]any, names)
			slots := make([]any, names)
			for i := range slots {
				name := fmt.Appendf(nil, "benchmark.application.region.worker.%06d.requests.count", i)
				owner := c.ResolveStreamName(name).(*StreamSeries)
				owners[i] = owner
				c.AddStreamPoint(name, 1, 1, &owners[i])
				slots[i] = owner
				if aliases {
					// Model two connections that resolve across a weak index
					// replacement while the first dictionary remains live.
					slots[i] = &StreamSeries{name: owner.name, cache: c, hash: owner.hash}
				}
			}
			for i := range slots {
				c.AddStreamPoint(slots[i].(*StreamSeries).StreamName(), 2, 2, &slots[i])
			}
			b.ReportAllocs()
			b.ResetTimer()
			cpuStart := compactCPUTime()
			var random uint64 = 1
			for i := range b.N {
				random = random*6364136223846793005 + 1
				slot := &slots[(random>>32)&(names-1)]
				c.AddStreamPoint((*slot).(*StreamSeries).StreamName(), float64(i%29), int64(i/names)+3, slot)
			}
			cpu := compactCPUTime() - cpuStart
			b.StopTimer()
			b.ReportMetric(float64(cpu)/float64(b.N), "cpu-ns/point")
			runtime.KeepAlive(owners)
		})
	}
}
