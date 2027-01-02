package persister

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/cache"
)

// spec: Automatic writeout funds at least 1,440 updates per second for the replay-only fixture unless capped lower.
func TestPerfAutomaticRateFundsCaptureReplay(t *testing.T) {
	for _, ceiling := range []int{-1, 0, 1000, 2000} {
		t.Run(fmt.Sprint(ceiling), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := &Whisper{}
				p.SetMaxUpdatesPerSecond(-1)
				defer p.stopAutoUpdateRate()
				s := cache.WriteoutState{Metrics: 190000, Points: 200000000, Eligible: 190000, MeanDelay: 30 * time.Minute, MaxDelay: 30 * time.Minute}
				p.autoUpdate.floor, p.autoUpdate.ceiling = 750, ceiling
				p.sampleAutoUpdateRateLocked(s)
				time.Sleep(5 * time.Second)
				s.ReplayPoints = 800000 // 160,000 points/s; no direct receiver input.
				p.writeStats.shared.observe(100000, time.Second, nil)
				p.writeStats.shared.updates.Store(750)
				p.sampleAutoUpdateRateLocked(s)
				want := 1440
				if ceiling > 0 {
					want = min(want, ceiling)
				}
				if got := p.autoUpdate.ordinary; got < want || ceiling > 0 && got > ceiling {
					t.Fatalf("replay demand: rate=%d want>=%d ceiling=%d", got, want, ceiling)
				}
			})
		})
	}
}
