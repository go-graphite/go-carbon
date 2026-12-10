package cache

import (
	"fmt"
	"math"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/points"
)

func TestStartupCaptureDrainConvergence(t *testing.T) {
	t.Parallel()
	// Scale points/s, updates/s and name count by 20,000, preserving batch
	// sizes. The two lanes model sparse and dense names in a 4.13B checkpoint.
	const thinNames, fullNames = 510, 98
	const checkpointPoints = thinNames*220 + fullNames*960
	const updates, intake, replayBudget = 45, 25_500, 30_000 // per 30s
	const windows, initialLag = 20, 3

	names := make([]string, thinNames+fullNames)
	for i := range names {
		names[i] = fmt.Sprintf("metric.%04d", i)
	}
	checkpointDir, checkpointRoot := t.TempDir(), t.TempDir()
	// Generate the immutable checkpoint on the first arm's clock and keep
	// it for both arms. Each cache gets an independent open and restore.
	checkpointWritten := false
	prepareCheckpoint := func(t *testing.T) {
		t.Helper()
		if checkpointWritten {
			return
		}
		old := time.Now().Add(-20 * time.Minute)
		writeRestartCheckpoint(t, checkpointDir, checkpointRoot, func(write func(*points.Points) error) {
			for i, name := range names {
				count := 220
				if i >= thinNames {
					count = 960
				}
				if err := write(restartFixturePoints(name, count, old, 60)); err != nil {
					t.Fatal(err)
				}
			}
		})
		checkpointWritten = true
	}

	type result struct {
		firstMinute   int
		lagAtFiveMin  int
		caughtUpAfter int
		written       map[string][]points.Point
	}
	run := func(t *testing.T, capture bool) result {
		t.Helper()
		var res result
		synctest.Test(t, func(t *testing.T) {
			prepareCheckpoint(t)
			c := restoreRestartCheckpoint(t, checkpointDir, checkpointRoot, false)
			if c.Size() != checkpointPoints {
				t.Fatalf("checkpoint has %d points, want %d", c.Size(), checkpointPoints)
			}
			c.SetMaxSize(310_000)
			c.SetRecoveryMemory(func() (uint64, bool) { return 1 << 30, true })
			c.SetRecoveryDrain(true)
			if capture {
				c.SetCaptureDrain(true)
			}
			q := c.WriteoutQueue()
			q.update()
			var stream RecoveryStream
			var pending []*points.Points
			appendWindow := func(window int) {
				for i, name := range names {
					count := 20
					if i >= thinNames {
						count = 156
					}
					if i == len(names)-1 {
						count += 12 // 25,500 points per window.
					}
					pending = append(pending, restartFixturePoints(name, count, time.Now(), int64(2000+window*20)))
				}
			}
			for w := range initialLag {
				appendWindow(w)
			}
			res.written = make(map[string][]points.Point, len(names))
			commit := func(p *points.Points) {
				res.written[p.Metric] = append(res.written[p.Metric], p.Data...)
				c.Confirm(p)
			}
			replay := func(budget int) {
				source := stream.NextCaptured()
				for len(pending) > 0 {
					p := pending[0]
					n := len(p.Data)
					if n > budget || !c.HasRecoveryCapacityBatch(n, c.RecoveryMetricBytes([]byte(p.Metric))) {
						break
					}
					c.AddRecoveredFrom(p, source)
					budget -= n
					pending[0] = nil
					pending = pending[1:]
				}
			}
			for w := range windows {
				appendWindow(w + initialLag)
				replay(replayBudget)
				q.update()
				for range updates {
					p := restartFixtureTake(t, c)
					if w < 2 {
						res.firstMinute += len(p.Data)
					}
					commit(p)
				}
				if len(pending) == 0 && res.caughtUpAfter == 0 {
					res.caughtUpAfter = (w + 1) * 30
				}
				if res.caughtUpAfter != 0 && len(pending) != 0 {
					t.Fatal("replay fell behind again after catching up")
				}
				if w == 9 {
					for _, p := range pending {
						res.lagAtFiveMin += len(p.Data)
					}
				}
				time.Sleep(30 * time.Second)
			}

			// Remove the fixed write budget and compare all successful writes.
			// A later correction to the same timestamp must keep its position.
			for len(pending) > 0 || !c.IsEmpty() {
				before := len(pending)
				replay(replayBudget)
				q.update()
				drained := 0
				for metric := q.TryGet(); metric != ""; metric = q.TryGet() {
					p, ok := c.PopNotConfirmed(metric)
					if !ok {
						t.Fatalf("missing queued metric %q", metric)
					}
					commit(p)
					drained++
				}
				if before == len(pending) && drained == 0 {
					t.Fatal("no progress draining capture")
				}
				time.Sleep(30 * time.Second)
			}
			if c.PendingOutstanding() != 0 {
				t.Fatal("checkpoint did not confirm")
			}
			total := 0
			for _, data := range res.written {
				total += len(data)
			}
			if want := checkpointPoints + (windows+initialLag)*intake; total != want {
				t.Fatalf("confirmed %d points, want %d", total, want)
			}
		})
		return res
	}

	before := run(t, false)
	after := run(t, true)
	t.Logf("first minute commit/intake %.3fx -> %.3fx (%d -> %d points); five-minute lag %d -> %d points; catch-up after %ds",
		float64(before.firstMinute)/(2*intake), float64(after.firstMinute)/(2*intake), before.firstMinute, after.firstMinute,
		before.lagAtFiveMin, after.lagAtFiveMin, after.caughtUpAfter)
	if before.firstMinute >= 2*intake || before.lagAtFiveMin <= initialLag*intake || before.caughtUpAfter != 0 {
		t.Fatal("lexical drain did not reproduce sub-intake commits and growing replay lag")
	}
	if after.firstMinute*10 < 2*intake*11 || after.lagAtFiveMin >= initialLag*intake || after.caughtUpAfter == 0 {
		t.Fatal("capture drain did not make commit and replay progress under continuing intake")
	}
	if len(after.written) != len(before.written) {
		t.Fatal("written metric count changed")
	}
	for name, want := range before.written {
		if !slices.EqualFunc(after.written[name], want, func(a, b points.Point) bool {
			return a.Timestamp == b.Timestamp && math.Float64bits(a.Value) == math.Float64bits(b.Value)
		}) {
			t.Fatalf("timestamp, value bits or per-metric order changed for %q", name)
		}
	}
}

// Both policies get the same capture stream, write slots and shared work budget.
// The eager arm is the capture policy before eligibility was restored: its rich
// split and dispatch preference are still enabled, but all batches are ready.
func TestStartupCapturePacingUnderSustainedIntake(t *testing.T) {
	t.Parallel()
	const names, denseNames, scale = 146, 29, 80_000
	const intake, slots = 6_375, 15 // per 30s: 17M/s and 40k updates/s
	const ticks, initialLag = 20, 5 // initial durable backlog of 2.55B points
	const replayWork, updateWork = 15_500, 780
	type window struct{ committed, updates, replayed, lag int }
	type result struct {
		windows []window
		written map[string][]points.Point
	}
	run := func(t *testing.T, eager bool) result {
		t.Helper()
		res := result{written: make(map[string][]points.Point, names)}
		synctest.Test(t, func(t *testing.T) {
			keys := make([]string, names)
			for i := range keys {
				keys[i] = fmt.Sprintf("series.%04d", i)
			}
			const savedPerName = 154 // about 1.8B resident checkpoint points
			c := restartFixtureWithCheckpoint(t, false, func(write func(*points.Points) error) {
				for _, name := range keys {
					if err := write(restartFixturePoints(name, savedPerName, time.Now(), 10)); err != nil {
						t.Fatal(err)
					}
				}
			})
			c.SetMaxSize(500_000) // 40B point ceiling
			c.SetRecoveryMemory(func() (uint64, bool) { return 64 << 20, true })
			c.SetCaptureDrain(true)
			if eager {
				if err := c.SetWriteoutBatching(0, 0); err != nil {
					t.Fatal(err)
				}
			}
			q := c.WriteoutQueue()
			var stream RecoveryStream
			source := stream.NextCaptured()
			var pending []*points.Points
			queued := 0
			appendWindow := func(w int) {
				for j := range keys {
					i := (j + w*137) % len(keys)
					n := 15
					if i < denseNames {
						n = 159
					}
					if i == 0 {
						n += 9 // exactly 6,375 points per step
					}
					p := restartFixturePoints(keys[i], n, time.Now(), int64(1000+w*30))
					pending = append(pending, p)
					queued += n
				}
			}
			replay := func(budget int) int {
				done := 0
				for len(pending) > 0 {
					p := pending[0]
					n := len(p.Data)
					if n > budget-done || !c.HasRecoveryCapacityBatch(n, c.RecoveryMetricBytes([]byte(p.Metric))) {
						break
					}
					c.AddCapturedFrom(p, source)
					done += n
					pending[0] = nil
					pending = pending[1:]
				}
				queued -= done
				return done
			}
			write := func(limit int) (total, updates int) {
				q.update()
				for updates < limit {
					name := q.TryGet()
					if name == "" {
						break
					}
					p, ok := c.PopNotConfirmed(name)
					if !ok {
						t.Fatalf("queued batch disappeared for %q", name)
					}
					res.written[name] = append(res.written[name], p.Data...)
					total += len(p.Data)
					updates++
					c.Confirm(p)
				}
				return total, updates
			}
			for w := range initialLag {
				appendWindow(w)
			}
			updateCost := slots * updateWork
			for w := range ticks {
				appendWindow(w + initialLag)
				// A store update competes with codec/replay CPU on the same host.
				// Charge the same fixed per-update work in both arms. These are
				// model units, independent of the codec throughput benchmark.
				replayed := replay(replayWork - updateCost)
				committed, updates := write(slots)
				updateCost = (updateCost + updates*updateWork) / 2
				res.windows = append(res.windows, window{committed, updates, replayed, queued})
				time.Sleep(30 * time.Second)
			}
			c.SetRecoveryDrain(true)
			for len(pending) > 0 || !c.IsEmpty() {
				replayed := replay(replayWork)
				_, updates := write(names)
				if replayed == 0 && updates == 0 {
					t.Fatal("capture stopped making progress")
				}
				time.Sleep(30 * time.Second)
			}
			if source.Pending() != 0 || c.PendingOutstanding() != 0 {
				t.Fatal("source or checkpoint remains unconfirmed")
			}
		})
		return res
	}
	before, after := run(t, true), run(t, false)
	best, caughtUp := 0, 0
	thinWindows := 0
	for i, w := range after.windows {
		if i > 0 && w.lag == 0 && after.windows[i-1].lag == 0 && caughtUp == 0 {
			caughtUp = (i + 1) * 30
		}
		b := before.windows[i]
		if i >= 2 && i%2 == 1 {
			prev, prevBefore := after.windows[i-1], before.windows[i-1]
			beforePPU := float64(b.committed+prevBefore.committed) / float64(max(1, b.updates+prevBefore.updates))
			if beforePPU >= 180 && beforePPU <= 370 && b.replayed+prevBefore.replayed < 2*intake {
				thinWindows++
			}
			t.Logf("%3ds eager %.1f ppu %.2fM/s lag %.2fB; paced %.1f ppu %.2fM/s lag %.2fB, replay %.2fM/s -> %.2fM/s",
				(i+1)*30, beforePPU,
				float64(b.committed+prevBefore.committed)*scale/60e6, float64(b.lag)*scale/1e9,
				float64(w.committed+prev.committed)/float64(max(1, w.updates+prev.updates)),
				float64(w.committed+prev.committed)*scale/60e6, float64(w.lag)*scale/1e9,
				float64(b.replayed+prevBefore.replayed)*scale/60e6, float64(w.replayed+prev.replayed)*scale/60e6)
			if i < 10 {
				best = max(best, w.committed+prev.committed)
			}
		}
	}
	if thinWindows < ticks/4 || before.windows[ticks-1].lag <= initialLag*intake {
		t.Fatal("eager capture did not reproduce thin commits and rising replay lag")
	}
	if caughtUp == 0 || after.windows[ticks-2].lag != 0 || after.windows[ticks-1].lag != 0 {
		t.Fatal("paced capture did not sustain catch-up by ten minutes")
	}
	t.Logf("paced replay was caught up on two consecutive samples by %ds", caughtUp)
	if best*10 < 2*intake*11 {
		t.Fatal("no paced minute above 1.10x intake by five minutes")
	}
	total := 0
	for name, want := range before.written {
		total += len(want)
		if !slices.EqualFunc(after.written[name], want, func(a, b points.Point) bool {
			return a.Timestamp == b.Timestamp && math.Float64bits(a.Value) == math.Float64bits(b.Value)
		}) {
			t.Fatalf("timestamp, value bits or FIFO changed for %q", name)
		}
	}
	if len(after.written) != names || total != names*154+(initialLag+ticks)*intake {
		t.Fatalf("point union changed (%d names, %d points)", len(after.written), total)
	}
}
