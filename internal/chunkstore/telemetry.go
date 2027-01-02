package chunkstore

import (
	"sync"
	"time"

	"github.com/cockroachdb/fifo"
	"github.com/cockroachdb/pebble"
)

type rangeCacheSnapshot struct{ bytes, hits, misses uint64 }

func (s *Store) rangeCacheSnapshot() (out rangeCacheSnapshot) {
	if s.rangeDelCache != nil {
		m := s.rangeDelCache.Metrics()
		out = rangeCacheSnapshot{uint64(m.Size), uint64(m.Hits), uint64(m.Misses)}
	}
	return
}

type storeBackendStats struct {
	metrics    *pebble.Metrics
	rangeCache rangeCacheSnapshot
	readSlots  fifo.SemaphoreStats
	loadSlots  fifo.SemaphoreStats
	at         time.Time
}

func (s *Store) backendStats(m *pebble.Metrics) *storeBackendStats {
	return &storeBackendStats{
		metrics: m, rangeCache: s.rangeCacheSnapshot(),
		readSlots: s.readSlots.Stats(), loadSlots: s.blockLoadSlots.Stats(),
		at: time.Now(),
	}
}

type storeControlStats struct {
	pacing   compactionPacingStats
	cold     ColdPackStats
	relayout RelayoutStats
	sidecars SidecarInventory
}

// TelemetryStats only reads in-memory telemetry. It uses the last background
// backend sample and live counters. Busy controls retain their last observation.
func (s *Store) TelemetryStats() (Stats, SidecarInventory, bool) {
	backend := s.telemetryBackend.Load()
	if backend == nil {
		return Stats{}, SidecarInventory{}, false
	}
	controls := s.sampleTelemetryControls()
	return s.statsFrom(backend, controls), controls.sidecars, true
}

// sampleTelemetryControls keeps snapshots in observation order by publishing
// before unlocking. The previous snapshot remains available under contention.
func (s *Store) sampleTelemetryControls() *storeControlStats {
	c := s.compactionControl
	locks := []*sync.Mutex{&c.mu, &c.pacer.mu, &c.flushPacer.mu,
		&s.coldPack.mu, &s.relayout.guard.mu, &s.relayout.reclaim.mu, &s.sidecars.mu}
	for i, mu := range locks {
		if !mu.TryLock() {
			for j := i - 1; j >= 0; j-- {
				locks[j].Unlock()
			}
			return s.telemetryControls.Load()
		}
	}
	controls := &storeControlStats{
		pacing: c.statsLocked(c.pacer.rate, c.flushPacer.rate),
		cold:   s.coldPack.stats, relayout: s.relayoutAtomicStats(),
		sidecars: s.sidecars.inventoryLocked(),
	}
	s.relayout.guard.statsLocked(&controls.relayout)
	s.relayout.reclaim.statsLocked(&controls.relayout)
	s.telemetryControls.Store(controls)
	for i := len(locks) - 1; i >= 0; i-- {
		locks[i].Unlock()
	}
	return controls
}

// TelemetryAge makes a stalled background observation visible without making
// collectors wait for it. Counters read from atomics remain current.
func (s *Store) TelemetryAge() time.Duration {
	if backend := s.telemetryBackend.Load(); backend != nil {
		return time.Since(backend.at)
	}
	return 0
}

type writeStallStats struct {
	count    uint64
	duration time.Duration
	since    time.Time
	reason   string
}

func (s *Store) writeStallSnapshot() writeStallStats {
	if stall := s.stallStats.Load(); stall != nil {
		return *stall
	}
	return writeStallStats{}
}
