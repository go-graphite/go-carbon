package carbonserver

import (
	"fmt"
	"math"
	"sync/atomic"
	"testing"

	"github.com/go-graphite/go-carbon/helper"
	"github.com/go-graphite/go-carbon/points"
)

func BenchmarkQuotaAdmission(b *testing.B) {
	const names = 4096
	var stored, rejected, newNames [names]string
	for i := range names {
		prefix := fmt.Sprintf("aggregations.secondly.team_%02d.platform.region_%d.component", i%64, i%7)
		stored[i] = fmt.Sprintf("%s.stored_%04d", prefix, i)
		rejected[i] = fmt.Sprintf("%s.rejected_%04d", prefix, i)
		newNames[i] = fmt.Sprintf("aggregations.secondly.room.platform.region_%d.component.admitted_%04d", i%7, i)
	}
	index := newAdmissionTestTrie(b, stored[:], true, func(string) (int64, int64, int64) { return 7, 11, 13 },
		&Quota{Pattern: "/", Throughput: math.MaxInt64},
		&Quota{Pattern: "aggregations.secondly", Throughput: math.MaxInt64},
		&Quota{Pattern: "aggregations.secondly.team_*", Metrics: 64, DroppingPolicy: QDPNew},
	)
	listener := NewCarbonserverListener(nil)
	listener.UpdateFileIndex(&fileIndex{trieIdx: index})

	for _, scenario := range []struct {
		label   string
		names   []string
		inCache bool
		reject  bool
	}{
		{"Rejected", rejected[:], false, true},
		{"Readmitted", stored[:], false, false},
		{"New", newNames[:], false, false},
		{"Cached", stored[:], true, false},
	} {
		b.Run(scenario.label, func(b *testing.B) {
			var hashes [names]uint64
			var states [names]any
			point := points.OnePoint("", 1, 1)
			for i, name := range scenario.names {
				point.Metric, hashes[i] = name, helper.HashString(name)
				if listener.ShouldThrottleMetricWithHash(point, scenario.inCache, hashes[i], &states[i]) != scenario.reject {
					b.Fatalf("unexpected decision for %s", name)
				}
			}
			var workers atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				ps := points.OnePoint("", 1, 1)
				i := workers.Add(1) * 127
				for pb.Next() {
					j := i & (names - 1)
					ps.Metric = scenario.names[j]
					var state any
					if scenario.inCache {
						state = states[j]
					}
					if listener.ShouldThrottleMetricWithHash(ps, scenario.inCache, hashes[j], &state) != scenario.reject {
						b.Errorf("unexpected decision for %s", ps.Metric)
						return
					}
					i++
				}
			})
		})
	}
}
