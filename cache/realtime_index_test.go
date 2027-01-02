package cache

import (
	"fmt"
	"sync"
	"testing"

	"github.com/go-graphite/go-carbon/helper"
	"github.com/go-graphite/go-carbon/points"
)

// spec: The realtime Bloom filter uses the insert's routing hash for both membership checks and insertion.
func TestPerfRealtimeBloomReusesRoutingHash(t *testing.T) {
	for _, seeded := range []bool{true, false} {
		t.Run(fmt.Sprintf("seeded=%t", seeded), func(t *testing.T) {
			core := New()
			defer core.Stop()
			core.SetBloomSize(100)
			ready := make(chan string, 1)
			core.SetNewMetricsChan(ready)
			const name = "realtime.routed"
			routingHash := helper.HashString("realtime.forced-routing-hash")
			nameHash := helper.HashString(name)
			filter := core.newMetricCf.Load()
			if seeded {
				filter.Add(routingHash)
			}
			if filter.Has(nameHash) || filter.Has(routingHash) != seeded {
				t.Fatal("fixture cannot distinguish the routing and recomputed hashes")
			}

			metric := RecoveryMetric{name: name, hash: routingHash}
			core.AddRecoveryMetric(metric, points.OnePoint(name, 1, 1), nil, true)
			if core.Size() != 1 {
				t.Fatal("point was not admitted")
			}
			if seeded {
				if len(ready) != 0 {
					t.Error("Bloom membership missed the seeded routing hash")
				}
			} else if len(ready) != 1 {
				t.Error("Bloom miss did not notify discovery")
			}
			if !filter.Has(routingHash) || filter.Has(nameHash) {
				t.Fatal("Bloom insertion used a recomputed name hash instead of the routing hash")
			}
		})
	}
}

// spec: A full 1-slot realtime channel never blocks point admission and retries the notification once space returns.
func TestPerfRealtimeIndexRetriesAfterOverflow(t *testing.T) {
	c := New()
	c.SetBloomSize(100)
	ch := make(chan string, 1)
	c.SetNewMetricsChan(ch)
	ch <- "queue.full"
	c.Add(points.OnePoint("retry.metric", 1, 1))
	if c.stat.droppedRealtimeIndex != 1 || c.Size() != 1 {
		t.Fatal("overflow must count the notification and retain its datapoint")
	}
	<-ch
	c.Add(points.OnePoint("retry.metric", 2, 2))
	select {
	case metric := <-ch:
		if metric != "retry.metric" {
			t.Fatalf("unexpected notification: %s", metric)
		}
	default:
		t.Fatal("a failed enqueue must be retried on the next sample")
	}
	c.Add(points.OnePoint("retry.metric", 3, 3))
	if len(ch) != 0 {
		t.Fatal("successful notifications must remain deduplicated")
	}
	if got := c.Get("retry.metric"); len(got) != 3 {
		t.Fatalf("lost datapoints: %v", got)
	}
}

func TestRealtimeIndexConcurrentBloom(t *testing.T) {
	c := New()
	c.SetBloomSize(1000)
	c.SetNewMetricsChan(make(chan string, 1000))
	var workers sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		workers.Add(1)
		go func(worker int) {
			defer workers.Done()
			for i := 0; i < 100; i++ {
				c.Add(points.OnePoint(fmt.Sprintf("metric.%d.%d", worker, i), 1, 1))
				c.newMetricCf.Load().Cardinality()
			}
		}(worker)
	}
	workers.Wait()
	if c.Size() != 800 {
		t.Fatalf("lost datapoints: %d", c.Size())
	}
}

func BenchmarkRealtimeIndexAdd(b *testing.B) {
	for _, scenario := range []string{"known", "new", "overflow"} {
		b.Run(scenario, func(b *testing.B) {
			c := New()
			c.SetMaxSize(0)
			c.SetBloomSize(uint64(max(1000000, b.N)))
			ch := make(chan string, 1)
			c.SetNewMetricsChan(ch)
			nameCount := 1
			if scenario == "new" {
				nameCount = b.N
			}
			names := make([]string, nameCount)
			for i := range names {
				names[i] = fmt.Sprintf("benchmark.metric.%d", i)
			}
			if scenario == "known" {
				c.Add(points.OnePoint(names[0], 1, 1))
				<-ch
				c.Pop(names[0])
			} else if scenario == "overflow" {
				ch <- "full"
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				name := names[i%len(names)]
				if scenario == "known" {
					name = names[0]
				}
				c.Add(points.OnePoint(name, 1, 1))
				c.Pop(name)
				if scenario == "new" {
					select {
					case <-ch:
					default:
					}
				}
			}
		})
	}
}

func TestRealtimeIndexItemRemembersFilterGeneration(t *testing.T) {
	c := New()
	c.SetBloomSize(100)
	ch := make(chan string, 1)
	c.SetNewMetricsChan(ch)
	c.AddPoint([]byte("metric"), 1, 1)
	<-ch
	before := c.GetShard("metric").items.get("metric").indexGeneration
	c.AddPoint([]byte("metric"), 2, 2)
	if len(ch) != 0 {
		t.Fatal("an indexed item notified twice")
	}
	c.SetBloomSize(100)
	c.AddPoint([]byte("metric"), 3, 3)
	if len(ch) != 1 || c.GetShard("metric").items.get("metric").indexGeneration == before {
		t.Fatal("a replacement filter did not invalidate the item's notification")
	}
}

func TestRealtimeIndexConcurrentFilterReplacement(t *testing.T) {
	c := New()
	c.SetBloomSize(100)
	c.SetNewMetricsChan(make(chan string, 1))
	c.SetMetricExists(func(string) bool { return true })
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 1000 {
			c.AddPoint([]byte("metric"), 1, 1)
		}
	})
	for range 20 {
		c.SetBloomSize(100)
		c.Stat(func(string, float64) {})
	}
	wg.Wait()
	if c.Size() != 1000 {
		t.Fatal("filter replacement lost points")
	}
}

func TestRealtimeQueueIgnoresBloomFalsePositives(t *testing.T) {
	for _, bloom := range []uint64{0, 100} {
		c := New()
		c.SetBloomSize(bloom)
		q := helper.NewMetricQueue()
		c.SetNewMetricsQueue(q)
		checks := 0
		c.SetMetricExists(func(string) bool { checks++; return false })
		if f := c.newMetricCf.Load(); f != nil {
			f.Add(helper.HashString("unknown.metric"))
		}
		for i := range 100 {
			c.Add(points.OnePoint("unknown.metric", 1, int64(i)))
		}
		if q.Len() != 1 || checks != 1 || c.stat.droppedRealtimeIndex != 0 {
			t.Fatalf("pending=%d checks=%d drops=%d", q.Len(), checks, c.stat.droppedRealtimeIndex)
		}
		c.Pop("unknown.metric")
		c.Add(points.OnePoint("unknown.metric", 2, 101))
		if q.Len() != 1 {
			t.Fatal("cache eviction duplicated pending name")
		}
	}
}

func BenchmarkRealtimeProducer(b *testing.B) {
	for _, mode := range []string{"channel-bloom", "pending"} {
		for _, scenario := range []string{"cached", "evicted"} {
			b.Run(mode+"/"+scenario, func(b *testing.B) {
				c := New()
				c.SetMaxSize(0)
				c.SetBloomSize(1000000)
				if mode == "pending" {
					c.SetNewMetricsQueue(helper.NewMetricQueue())
				} else {
					c.SetNewMetricsChan(make(chan string, 1))
				}
				c.AddPoint([]byte("benchmark.metric"), 1, 1)
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					c.AddPoint([]byte("benchmark.metric"), 1, int64(i))
					if scenario == "evicted" {
						c.Pop("benchmark.metric")
					}
				}
			})
		}
	}
}
