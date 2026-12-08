//go:build unix

package carbon

import (
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/cache"
	"github.com/go-graphite/go-carbon/points"
)

func TestStartupReplayLiveFirstCapacityModel(t *testing.T) {
	// Each tick has five shared work slots and offers two live appends. An
	// unpaced reader can take all the slots while it has a replay backlog.
	const live, capacity, initial = 2, 5, 80
	// The model runs at an 8-append queue scale; production uses a larger bound.
	defer func(bound int64) { startupAppendBacklog = bound }(startupAppendBacklog)
	startupAppendBacklog = 8
	run := func(paced bool) (maxPending, backlog, yields int) {
		sh := &startupShard{}
		backlog = initial
		for tick := range 100 {
			sh.pending.Add(live)
			pending := int(sh.pending.Load())
			maxPending = max(maxPending, pending)
			replayed := 0
			if paced && sh.appendPressure() {
				yields++
			} else {
				replayed = min(capacity, backlog)
			}
			appended := min(pending, capacity-replayed)
			sh.pending.Add(-int64(appended))
			backlog += appended - replayed
			if paced && tick == 15 {
				margin := int64((initial - backlog) / (tick + 1))
				if margin <= 0 || captureTimeLimit(int64(backlog), margin) <= 0 {
					t.Fatalf("yielding reader failed to make positive net progress: backlog=%d margin=%d", backlog, margin)
				}
			}
		}
		return maxPending, backlog + int(sh.pending.Load()), yields
	}
	unpaced, _, _ := run(false)
	bounded, backlog, yields := run(true)
	if unpaced <= bounded || bounded > int(startupAppendBacklog)+live || yields == 0 || backlog > live {
		t.Fatalf("peak pending unpaced=%d paced=%d, remaining=%d, yield ticks=%d", unpaced, bounded, backlog, yields)
	}
	if eta := captureTimeLimit(50, 0); eta >= 0 {
		t.Fatalf("zero spare capacity produced an ETA of %v", eta)
	}
	t.Logf("peak pending unpaced=%d paced=%d, yield ticks=%d, remaining=%d (one tick of new live work)", unpaced, bounded, yields, backlog)
}

func TestStartupReplayLiveFirstLatencyAndDiskReserve(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &startupInput{started: time.Now(), stop: make(chan struct{}), replayStop: make(chan struct{})}
		s.shards = []*startupShard{{owner: s}, {owner: s}, {owner: s}, {owner: s}}
		busy := s.shards[1]
		busy.pending.Store(1)
		busy.appendDue.Store(int64(startupAppendLatency))
		if busy.appendPressure() {
			t.Fatal("healthy single append triggered pacing")
		}
		time.Sleep(startupAppendLatency)
		if !busy.appendPressure() {
			t.Fatal("slow append below the queue bound did not trigger pacing")
		}
		if got := s.historyAppenders(1, 2); !slices.Equal(got, []*startupShard{busy, s.shards[3]}) {
			t.Fatal("old shard did not follow its live hash partitions")
		}
		if got := s.historyAppenders(5, 8); !slices.Equal(got, []*startupShard{busy}) {
			t.Fatal("larger old shard set did not fold into the live shard set")
		}
		pacer := startupReplayPacer{owner: s}
		defer pacer.close()
		s.paused.Store(true) // The disk pause metric reflects any earlier pause.
		done := make(chan error, 1)
		go func() { done <- pacer.wait(busy) }()
		synctest.Wait()
		if s.replayYields.Load() != 1 || len(done) != 0 {
			t.Fatal("replay did not yield during a slow append")
		}
		s.diskWaiters.Store(1)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		s.diskWaiters.Store(0)
		go func() { done <- pacer.wait(busy) }()
		synctest.Wait()
		if len(done) != 0 {
			t.Fatal("pacing did not resume after disk pressure cleared")
		}
		close(s.replayStop)
		if err := <-done; !errors.Is(err, errStartupReplayStopped) {
			t.Fatal("yield ignored cancellation", err)
		}
	})
}

func TestStartupReplayLiveFirstDrainAndHandoff(t *testing.T) {
	for _, mode := range []string{"drain", "handoff"} {
		t.Run(mode, func(t *testing.T) {
			s, app, core, _ := directCaptureFixture(t)
			hot, quiet := s.shards[0], s.shards[1]
			const hotName = "capture.hot"
			bits := []uint64{1 << 63, 0x7ff8000000000042, 1, 0xfff0000000000000}
			var want []points.Point
			record := func(i int) []byte {
				p := points.OnePoint(hotName, math.Float64frombits(bits[i%len(bits)]), int64(i%2)-7)
				want = append(want, p.Data[0])
				return p.AppendBinary(nil)
			}
			if err := hot.Write(record(0), 1); err != nil {
				t.Fatal(err)
			}
			if err := quiet.Write(points.OnePoint("capture.quiet", 4, -7).AppendBinary(nil), 1); err != nil {
				t.Fatal(err)
			}
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			once := sync.OnceFunc(func() { close(entered); <-release })
			s.observe = func(*points.Points) { once() }
			burst := startupAppendBacklog + 1
			done := make(chan error, int(burst))
			hot.SubmitCapture(record(1), 1, done)
			<-entered
			for i := 2; i <= int(burst); i++ {
				hot.SubmitCapture(record(i), 1, done)
			}
			app.finishStartupInput(core)
			awaitCapture(t, func() bool { return s.replayYields.Load() > 0 && quiet.live.Load() })
			if pending := hot.pending.Load(); pending != burst || hot.applied.Load().offset != 0 || s.replayedPoints.Load() != 1 {
				t.Fatalf("busy reader passed the gate or blocked its peer: pending=%d replayed=%d", pending, s.replayedPoints.Load())
			}
			if mode == "handoff" {
				paused := make(chan struct{})
				go func() {
					s.pauseReplay()
					close(paused)
				}()
				<-s.replayDone // The hot reader cancels while its append is still held.
				unblock()
				<-paused
			} else {
				unblock()
			}
			for range burst {
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			}
			if mode == "handoff" {
				if hot.applied.Load().offset != 0 {
					t.Fatal("cancelled reader advanced its durable frontier")
				}
				s.receiver.Stop()
				if err := s.close(); err != nil {
					t.Fatal(err)
				}
				next, err := openStartupInputWithPolicy(s.path, s.policy)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = next.close() })
				core = cache.New()
				core.SetMaxSize(0)
				app.Config.InputLog.Enabled = false
				app.startupInput = next
				app.finishStartupInput(core)
				awaitCapture(t, func() bool { return allCaptureLive(next) })
				if next.historyPoints.Load() != burst+2 {
					t.Fatal("successor lost or duplicated durable points", next.historyPoints.Load())
				}
			} else {
				goDirect(t, s)
				if s.points.Load() != s.replayedPoints.Load() || hot.pending.Load() != 0 {
					t.Fatal("direct switch did not drain capture")
				}
			}
			got := core.Get(hotName)
			if len(got) != len(want) {
				t.Fatalf("replayed %d points, want %d", len(got), len(want))
			}
			for i, p := range got {
				if p.Timestamp != want[i].Timestamp || math.Float64bits(p.Value) != math.Float64bits(want[i].Value) {
					t.Fatalf("point %d changed: got %#v want %#v", i, p, want[i])
				}
			}
		})
	}
}

func TestStartupReplayHealthySyncQueueDoesNotPace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Measured on a production store whose capture disk syncs in ~28 ms:
		// about 70 appends per shard waited on the same sync while capture kept
		// up with input. Replay must run in that state and yield once the queue
		// nears its 256-request capacity or one append is stuck.
		s := &startupInput{started: time.Now()}
		sh := &startupShard{owner: s}
		sh.pending.Store(70)
		sh.appendDue.Store(int64(startupAppendLatency))
		time.Sleep(28 * time.Millisecond)
		if sh.appendPressure() {
			t.Fatal("a healthy sync-bound queue paused replay")
		}
		sh.pending.Store(startupAppendBacklog + 1)
		if !sh.appendPressure() {
			t.Fatal("a half-full request queue did not pause replay")
		}
		sh.pending.Store(1)
		time.Sleep(startupAppendLatency)
		if !sh.appendPressure() {
			t.Fatal("a stuck append did not pause replay")
		}
	})
}

func TestStartupReplayYieldsOnReceiveQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Replay can starve receivers through CPU and GC pressure while the
		// append queue stays short; the unread kernel queue shows it.
		s := &startupInput{started: time.Now(), stop: make(chan struct{}), replayStop: make(chan struct{})}
		s.shards = []*startupShard{{owner: s}}
		var queued atomic.Uint64
		done := make(chan struct{})
		go s.watchReceiveQueue(func() (uint64, bool) { return queued.Load(), true }, done)
		queued.Store(uint64(startupQueueHigh))
		time.Sleep(startupQueueSample + time.Millisecond)
		if !s.livePressure.Load() {
			t.Fatal("unread live input above the mark did not pause replay")
		}
		queued.Store(uint64(startupQueueHigh) / 2)
		time.Sleep(startupQueueSample)
		if !s.livePressure.Load() {
			t.Fatal("pressure cleared before the queue fell below the low mark")
		}
		queued.Store(uint64(startupQueueHigh) / 8)
		time.Sleep(startupQueueSample)
		if s.livePressure.Load() {
			t.Fatal("pressure stayed set after the queue drained")
		}
		close(done)
		synctest.Wait()
	})
}
