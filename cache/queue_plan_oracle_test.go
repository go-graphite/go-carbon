package cache

import (
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/points"
)

func legacyQueueDeadline(it *item, s *cacheSettings) time.Time {
	first := it.firstArrival
	if s.batching() && !s.writeoutPhase.IsZero() && !first.IsZero() {
		if it.count() >= s.minPointsFor(it) {
			return time.Time{}
		}
		period := s.writeoutMaxDelay
		elapsed := first.Sub(s.writeoutPhase) % period
		if elapsed < 0 {
			elapsed += period
		}
		phase := time.Duration(float64(period) * float64(it.sparseShare()) / (1 << 16))
		left := phase - elapsed
		if left <= 0 {
			left += period
		}
		return first.Add(left)
	}
	if it.has(itemStartup) && (s.writeoutStartupSpread || s.startupWriteout != nil) && !first.IsZero() {
		return s.writeoutWall(first.Add(s.delayFor(it)))
	}
	if it.count() >= s.minPointsFor(it) || first.IsZero() {
		return time.Time{}
	}
	return s.writeoutWall(first.Add(s.delayFor(it)))
}

// scanQueuePlanOracle visits every slot, even in regions with a cached
// deadline. It uses the original per-item deadline calculation.
func scanQueuePlanOracle(t *testing.T, c *Cache, now time.Time) ([]string, time.Time) {
	t.Helper()
	s := c.settings.Load().(*cacheSettings)
	batch := c.batchWrites(s)
	epochPhase := batch && s.writeoutPhase == time.Unix(0, 0)
	strategy := c.writeStrategy
	oldest := c.restartOrder != nil && c.restartOrder()
	if oldest {
		strategy = TimestampOrder
	}
	if c.recoveryDrain.Load() != noRecoveryDrain {
		strategy, oldest = MetricNameOrder, false
	}

	var ordered queue
	var byShard []queue
	var next time.Time
	for _, shard := range c.data {
		var ready queue
		for _, slot := range shard.items.slots {
			it := slot.item
			if it == nil {
				continue
			}
			if batch {
				at := legacyQueueDeadline(it, s)
				if got := writeoutDeadline(it, s); got != at {
					t.Fatalf("%s: deadline=%v want %v", it.Metric, got, at)
				}
				if epochPhase {
					if got := pacedQueueDeadline(it, s); got != at {
						t.Fatalf("%s: scan deadline=%v want %v", it.Metric, got, at)
					}
				}
				if now.Before(at) {
					if next.IsZero() || at.Before(next) {
						next = at
					}
					continue
				}
			}
			var key int64
			switch strategy {
			case MaximumLength:
				key = int64(it.count())
			case TimestampOrder:
				key = it.compact.firstTimestamp()
			}
			ready = append(ready, queueItem{it.Metric, key})
		}
		if strategy == Noop && len(ready) > 0 {
			byShard = append(byShard, ready)
		}
		ordered = append(ordered, ready...)
	}

	switch strategy {
	case Noop:
		ordered = ordered[:0]
		for len(byShard) > 0 {
			for i := 0; i < len(byShard); {
				ordered = append(ordered, byShard[i][0])
				byShard[i] = byShard[i][1:]
				if len(byShard[i]) > 0 {
					i++
				} else {
					byShard[i] = byShard[len(byShard)-1]
					byShard = byShard[:len(byShard)-1]
				}
			}
		}
	case MaximumLength:
		sort.Sort(sort.Reverse(byOrderKey(ordered)))
	case TimestampOrder:
		if oldest && c.restartWarm != nil {
			warm := 0
			for i, entry := range ordered {
				if c.restartWarm(entry.metric) {
					ordered[warm], ordered[i] = entry, ordered[warm]
					warm++
				}
			}
			sort.Sort(byOrderKey(ordered[:warm]))
			sort.Sort(byOrderKey(ordered[warm:]))
		} else {
			sort.Sort(byOrderKey(ordered))
		}
	case MetricNameOrder:
		sort.Slice(ordered, func(i, j int) bool { return ordered[i].metric < ordered[j].metric })
	}

	names := make([]string, len(ordered))
	for i, entry := range ordered {
		names[i] = entry.metric
	}
	return names, next
}

func queuePlanStats(c *Cache) map[string]float64 {
	stats := make(map[string]float64)
	c.Stat(func(name string, value float64) { stats[name] = value })
	return stats
}

func TestMakeQueuePlanMatchesOracle(t *testing.T) {
	for seed, opts := range []struct {
		name                       string
		strategy                   WriteStrategy
		phase, startup, sparse     bool
		hold, restart, pressure    bool
		noBatch, drain, wholeShard bool
	}{
		{name: "phased-noop", strategy: Noop, phase: true},
		{name: "phased-whole-shard", strategy: MaximumLength, phase: true, wholeShard: true},
		{name: "phased-restart", strategy: TimestampOrder, phase: true, startup: true, sparse: true, restart: true},
		{name: "relative-sparse-startup", strategy: MetricNameOrder, startup: true, sparse: true},
		{name: "relative-held", strategy: Noop, hold: true, wholeShard: true},
		{name: "unbatched", strategy: MaximumLength, noBatch: true},
		{name: "pressure", strategy: TimestampOrder, phase: true, pressure: true},
		{name: "recovery-drain", strategy: Noop, phase: true, drain: true},
	} {
		t.Run(opts.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rng := rand.New(rand.NewPCG(uint64(seed), 241))
				c := New()
				c.SetMaxSize(0)
				c.writeStrategy = opts.strategy
				if opts.restart {
					c.SetRestartOrder(func() bool { return true })
					c.restartWarm = func(name string) bool { return name[len(name)-1]%2 == 0 }
				}
				if !opts.noBatch {
					if err := c.SetWriteoutBatching(32+rng.IntN(32), 7*time.Second+13*time.Nanosecond); err != nil {
						t.Fatal(err)
					}
				}
				if err := c.SetWriteoutSpread([]float64{0.25, 0, 0.5}[seed%3]); err != nil {
					t.Fatal(err)
				}
				c.SetWriteoutPacing(opts.phase)
				c.SetWriteoutStartupSpread(opts.startup)
				c.SetWriteoutSparseSpread(opts.sparse)
				c.SetWriteoutScanYield(!opts.wholeShard)
				if opts.hold {
					c.PauseStartupWriteout()
				}

				var data [96]points.Point
				for i := range 12_000 {
					name := fmt.Sprintf("queue.oracle.%05d", i)
					n := 1 + rng.IntN(96)
					if opts.sparse && i%4 == 0 {
						n = 1 + rng.IntN(sparseMaxPoints)
					}
					for j := range n {
						data[j] = points.Point{Value: 1, Timestamp: int64(i%97 + j)}
					}
					c.AddPoints([]byte(name), data[:n])
					it := c.GetShard(name).items.get(name)
					it.firstArrival = time.Now().Add(time.Duration(rng.Int64N(int64(14*time.Second))) - 12*time.Second)
					switch i % 19 {
					case 0:
						it.firstArrival = time.Time{}
					case 1:
						it.firstArrival = time.Unix(-8, 76543)
					case 2:
						it.firstArrival = it.firstArrival.Round(0)
					case 3:
						it.firstArrival = time.Unix(0, math.MaxInt64).Add(time.Second)
					case 4:
						it.firstArrival = time.Unix(0, math.MinInt64).Add(-time.Second)
					}
					it.setFlag(itemStartup, (opts.startup || opts.hold) && i%3 == 0)
					it.setFlag(itemSparse, opts.sparse && i%4 == 0)
				}
				if opts.pressure {
					c.SetMaxSize(uint64(c.Size()))
				}
				c.SetRecoveryDrain(opts.drain)

				sawMixed := false
				for run := range 4 {
					if opts.hold && run == 2 {
						c.ResumeStartupWriteout(time.Now())
					}
					stats := queuePlanStats(c)
					now := time.Now()
					want, next := scanQueuePlanOracle(t, c, now)
					sawMixed = sawMixed || (len(want) > 0 && !next.IsZero())
					got, gotNext := c.makeQueueAt(now)
					if names := drainQueue(got); !slices.Equal(names, want) || gotNext != next {
						t.Fatalf("run %d: order equal=%t, ready=%d want %d, next=%v want %v",
							run, slices.Equal(names, want), len(names), len(want), gotNext, next)
					}
					stats["queueBuildCount"]++
					if run >= 2 {
						stats["queueWriteoutTime"] = 1
					}
					actual := queuePlanStats(c)
					if !maps.Equal(actual, stats) {
						for name, value := range actual {
							if value != stats[name] {
								t.Errorf("run %d: stat %s=%v want %v", run, name, value, stats[name])
							}
						}
						t.Fatalf("run %d: statistic sets differ", run)
					}
					// The second scan reuses summaries without advancing time.
					if run > 0 {
						time.Sleep(time.Second)
					}
				}
				if !opts.noBatch && !opts.pressure && !opts.drain && !sawMixed {
					t.Fatal("expected to compare both ready and deferred metrics")
				}
			})
		})
	}
}
