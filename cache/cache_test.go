package cache

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/points"
)

// The single-channel test helpers exercise the unreserved plan in isolation.
// Restart dispatch tests consume WriteoutQueue to exercise both lanes.
func (c *Cache) makeQueue() chan string {
	q, _ := c.makeQueueAt(time.Now())
	return q
}

func (c *Cache) makeQueueAt(now time.Time) (chan string, time.Time) {
	plan, next := c.makeQueuePlan(now, false)
	return plan.ordinary, next
}

// spec: Cache statistics report the size of 1 busy shard without waiting for its writer to release the lock.
func TestPerfCacheStatDoesNotWaitForWriter(t *testing.T) {
	core := New()
	defer core.Stop()
	const name = "perf.stat.busy"
	core.Add(points.OnePoint(name, 1, 1))
	shard := core.GetShard(name)
	shard.mu.Lock()
	finished := make(chan float64, 1)
	go func() {
		var size float64
		core.Stat(func(metric string, value float64) {
			if metric == "size" {
				size = value
			}
		})
		finished <- size
	}()
	select {
	case size := <-finished:
		shard.mu.Unlock()
		if size != 1 {
			t.Fatalf("busy shard reported %v points, want 1", size)
		}
	case <-time.After(250 * time.Millisecond):
		shard.mu.Unlock()
		<-finished
		t.Fatal("cache statistics waited for the shard writer")
	}
}

// spec: Sorted writeout serves the earlier of 2 nonempty metrics before the longer series.
func TestPerfSortedWriteoutServesOldest(t *testing.T) {
	core := New()
	defer core.Stop()
	if err := core.SetWriteStrategy("sorted"); err != nil {
		t.Fatal(err)
	}
	core.Add(points.OnePoint("later", 1, 20).Add(2, 21))
	core.Add(points.OnePoint("earlier", 3, 10))
	queue := core.makeQueue()
	if first, second := <-queue, <-queue; first != "earlier" || second != "later" {
		t.Fatalf("sorted writeout order: %q, %q", first, second)
	}
}

func TestCacheHas(t *testing.T) {
	c := New()
	if c.Has("hello.world") {
		t.Fatal("empty cache reports metric")
	}
	c.Add(points.OnePoint("hello.world", 42, 10))
	if !c.Has("hello.world") || c.Has("hello.other") {
		t.Fatal("Has does not match cache contents")
	}
	p, exists := c.PopNotConfirmed("hello.world")
	if !exists || !c.Has("hello.world") {
		t.Fatal("unconfirmed metric not reported as pending")
	}
	c.Confirm(p)
	if c.Has("hello.world") {
		t.Fatal("confirmed metric still reported as pending")
	}
	if c.stat.queryCnt != 0 {
		t.Fatalf("Has counted %d queries", c.stat.queryCnt)
	}
}

func TestCache(t *testing.T) {

	c := New()

	// init new metric channel
	ch := make(chan string, 3)
	c.SetNewMetricsChan(ch)
	// set bloom size
	c.SetBloomSize(3)

	c.Add(points.OnePoint("hello.world", 42, 10))

	if c.Size() != 1 {
		t.FailNow()
	}

	// check if new metric added to bloom filter
	if c.newMetricCf.Load().Empty() {
		t.FailNow()
	}

	// check if new metric added to new metric channel
	if len(c.newMetricsChan) != 1 {
		t.FailNow()
	}

	c.Add(points.OnePoint("hello.world", 15, 12))

	if c.Size() != 2 {
		t.FailNow()
	}

	q := c.WriteoutQueue()
	metric := q.Get(nil)

	if metric != "hello.world" {
		t.FailNow()
	}

	values, exists := c.PopNotConfirmed(metric)

	if !exists {
		t.FailNow()
	}

	if len(values.Data) != 2 {
		t.FailNow()
	}

	if c.Size() != 0 {
		t.FailNow()
	}
}

var cache *Cache

func createCacheAndPopulate(metricsCount int, maxPointsPerMetric int) *Cache {
	if cache != nil {
		return cache
	}
	cache = New()

	for i := 0; i < metricsCount; i++ {
		m := fmt.Sprintf("%d.metric.name.for.bench.test.%d", rand.IntN(metricsCount), i)

		p := points.OnePoint(m, 0, int64(i))
		for j := 0; j < rand.IntN(maxPointsPerMetric)+1; j++ {
			p.Add(0, int64(i+j))
		}
		cache.Add(p)
	}
	cache.makeQueue() // warmup
	return cache
}

func benchmarkStrategy(b *testing.B, strategy string) {
	cache := createCacheAndPopulate(1000*1000, 100)
	if err := cache.SetWriteStrategy(strategy); err != nil {
		b.Errorf("Can't set strategy %s", strategy)
	}
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		cache.makeQueue()
	}
}

func BenchmarkUpdateQueueMax(b *testing.B)  { benchmarkStrategy(b, "max") }
func BenchmarkUpdateQueueSort(b *testing.B) { benchmarkStrategy(b, "sorted") }
func BenchmarkUpdateQueueNoop(b *testing.B) { benchmarkStrategy(b, "noop") }
