package persister

import (
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/cache"
	"github.com/go-graphite/go-carbon/helper"
	whisper "github.com/go-graphite/go-whisper"
)

// spec: Sampling the writeout state for an automatic settings reload holds 0 locks shared with rate readers.
func TestPerfAutoReloadSamplesBeforeRateLock(t *testing.T) {
	p, next := &Whisper{updateTicker: helper.NewThrottleTicker(0)}, &Whisper{}
	next.SetMaxUpdatesPerSecond(-1)
	samples := 0
	next.SetAutoUpdateRate(func() cache.WriteoutState {
		samples++
		if !p.autoUpdate.mu.TryLock() {
			t.Error("reload held the shared rate mutex while scanning the queue")
		} else {
			p.autoUpdate.mu.Unlock()
		}
		return steadyUpdateState()
	}, 1, 10)
	p.ReloadSettings(next)
	defer p.stopAutoUpdateRate()
	defer p.settings().updateTicker.Stop()
	if samples != 1 {
		t.Fatalf("reload scanned %d times, want 1", samples)
	}
}

// spec: Warm-first recovery with 2 writers starts 2 independent writeout queue readers.
func TestPerfWarmFirstIndependentQueueReaders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var readers atomic.Int32
		p := &Whisper{
			metricStore:  &autoReloadWarmStore{},
			workersCount: 2,
			warmFirst:    true,
			recv: func(exit chan bool) string {
				readers.Add(1)
				<-exit
				return ""
			},
		}
		p.Stoppable.Start()
		defer p.Stoppable.Stop()
		p.startWarmFirst()
		synctest.Wait()
		if got := readers.Load(); got != 2 {
			t.Fatalf("while the queue is blocked, %d readers started, want 2", got)
		}
	})
}

// spec: After restart, a live demand floor of 4,000 updates per second still applies to the automatic rate.
func TestPerfLiveDemandFloorOutsideRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &Whisper{}
		defer p.stopAutoUpdateRate()
		p.autoUpdate.floor = 1
		state := cache.WriteoutState{Metrics: 1, Points: 1, MaxDelay: time.Minute, MeanDelay: time.Minute}
		p.sampleAutoUpdateRateLocked(state)
		time.Sleep(autoUpdateInterval)
		state.LivePoints = uint64(3883 * (autoUpdateInterval / time.Second))
		p.sampleAutoUpdateRateLocked(state)
		if got := p.autoUpdate.ordinary; got != 4000 {
			t.Fatalf("ordinary rate = %d, want 4,000 for ongoing live arrivals", got)
		}
	})
}

// spec: A write-lag observation publishes 0 counts if interrupted before the last of 256 points and all 256 on completion.
func TestPerfWriteLagPublishesWholeBatches(t *testing.T) {
	const batch = 256
	histogram := newWriteLagHistogram()
	point := &whisper.TimeSeriesPoint{Time: 100}
	input := make([]*whisper.TimeSeriesPoint, batch)
	for index := range input[:batch-1] {
		input[index] = point
	}
	now := time.Unix(102, 0)
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("the nil final point did not interrupt observation")
			}
		}()
		histogram.observePoints(input, now)
	}()
	if histogram.count != 0 || histogram.sum != 0 {
		t.Fatalf("interrupted observation published a partial batch: count=%d sum=%g", histogram.count, histogram.sum)
	}
	input[batch-1] = point
	histogram.observePoints(input, now)
	if histogram.count != batch || histogram.sum != batch*2 {
		t.Fatalf("completed observation: count=%d sum=%g, want %d and %d", histogram.count, histogram.sum, batch, batch*2)
	}
}
