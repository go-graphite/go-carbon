package cache

import (
	"fmt"
	"math"
	"os"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/points"
)

// Opt-in component reproduction: real stream identities, queue rebuilds and
// persister pops. No disk sink or TCP parsing is included in these timings.
func TestHourlyBurst(t *testing.T) {
	if os.Getenv("HOURLY_BURST") != "1" {
		t.Skip("set HOURLY_BURST=1")
	}
	existing, incoming := 2400000, 1600000
	if v, err := strconv.Atoi(os.Getenv("HOURLY_EXISTING")); err == nil {
		if v < 64 {
			t.Fatal("HOURLY_EXISTING must be at least 64")
		}
		existing = v
		incoming = v * 2 / 3
	}
	c := New()
	c.SetMaxSize(20000000000)
	if err := c.SetWriteoutBatching(960, 960*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := c.SetWriteoutSpread(.25); err != nil {
		t.Fatal(err)
	}
	c.SetWriteoutRestoreSpread(true)
	c.SetWriteoutSparseSpread(true)
	c.SetWriteoutPacing(true)
	// 96 points/name approximates the incumbent point/name ratio. Stagger
	// first arrivals through the 960-second residence window for active pops.
	data := make([]points.Point, 96)
	for i := range data {
		data[i] = points.Point{Value: float64(i) + .125, Timestamp: int64(1790000000 + i*10)}
	}
	for i := range existing {
		name := fmt.Sprintf("hourly.existing.%08d", i)
		c.Add(&points.Points{Metric: name, Data: data})
		sh := c.GetShard(name)
		it := sh.items.get(name)
		sh.writeout.add(it, -1)
		it.firstArrival = time.Now().Add(-time.Duration(i%960) * time.Second)
		sh.writeout.add(it, 1)
	}
	const writers = 64
	warm := make([][]*StreamSeries, writers)
	for w := range warm {
		warm[w] = make([]*StreamSeries, min(256, existing/writers))
		for j := range warm[w] {
			warm[w][j] = c.ResolveStreamName(fmt.Appendf(nil, "hourly.existing.%08d", w+j*writers)).(*StreamSeries)
			c.addStreamSeries(warm[w][j], 1, 1790001000)
		}
	}
	runtime.GC()
	abort := make(chan bool)
	var persisters sync.WaitGroup
	var popped atomic.Int64
	for range 96 {
		persisters.Go(func() {
			// Catalog scaling is 10x. Simulate storage completion at about
			// 1M points/s (one tenth the observed sink), rather than making an
			// in-memory sink drain orders of magnitude faster than ingestion.
			tick := time.NewTicker(10 * time.Millisecond)
			defer tick.Stop()
			for {
				select {
				case <-abort:
					return
				case <-tick.C:
				}
				name := c.WriteoutQueue().Get(abort)
				if name == "" {
					return
				}
				if p, ok := c.PopNotConfirmed(name); ok {
					popped.Add(int64(len(p.Data)))
					c.Confirm(p)
				}
			}
		})
	}
	var wg sync.WaitGroup
	samples := make([][]int64, writers)
	start := time.Now()
	for w := range writers {
		wg.Go(func() {
			local := make([]int64, 0, incoming/writers)
			for i := w; i < incoming; i += writers {
				// Mix a warm point with every cold admission, like long-lived streams.
				then := time.Now()
				c.addStreamSeries(warm[w][(i/writers)%len(warm[w])], 2, 1790001001)
				name := fmt.Appendf(nil, "hourly.new.%08d", i)
				series := c.ResolveStreamName(name).(*StreamSeries)
				c.addStreamSeries(series, math.Float64frombits(uint64(i)|0x3ff0000000000000), 1790001001)
				local = append(local, time.Since(then).Nanoseconds())
			}
			samples[w] = local
		})
	}
	wg.Wait()
	elapsed := time.Since(start)
	close(abort)
	persisters.Wait()
	// Join the current asynchronous queue rebuild as well.
	c.writeoutQueue.RLock()
	rebuild := c.writeoutQueue.rebuild
	c.writeoutQueue.RUnlock()
	<-rebuild(abort)
	all := make([]int64, 0, incoming)
	for _, s := range samples {
		all = append(all, s...)
	}
	slices.Sort(all)
	t.Logf("existing=%d incoming=%d shards=%d writers=%d persisters=96 GOMAXPROCS=%d elapsed=%s stall-p99=%s stall-max=%s points/s=%.0f popped-points=%d builds=%d", existing, incoming, shardCount, writers, runtime.GOMAXPROCS(0), elapsed, time.Duration(all[len(all)*99/100]), time.Duration(all[len(all)-1]), float64(2*incoming)/elapsed.Seconds(), popped.Load(), atomic.LoadUint32(&c.stat.queueBuildCnt))
}
