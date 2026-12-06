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
	// Scale points/s, updates/s and name count by 20,000, preserving batch
	// sizes. The two lanes model sparse and dense names in a 4.13B checkpoint.
	const thinNames, fullNames = 510, 98
	const checkpointPoints = thinNames*220 + fullNames*960
	const updates, intake, replayBudget = 45, 25_500, 30_000 // per 30s
	const windows, initialLag = 20, 3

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
			names := make([]string, thinNames+fullNames)
			for i := range names {
				names[i] = fmt.Sprintf("metric.%04d", i)
			}
			old := time.Now().Add(-20 * time.Minute)
			c := restartFixtureWithCheckpoint(t, false, func(write func(*points.Points) error) {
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
