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
