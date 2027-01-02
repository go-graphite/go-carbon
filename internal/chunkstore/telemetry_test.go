package chunkstore

import (
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

func TestTelemetryNeverWaitsForControlLocks(t *testing.T) {
	s, err := Open("store", Options{fs: vfs.NewMem(), CacheSize: 1 << 20, MemTableSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.StopBackground()
	if err := s.SetCompactionRate(12345); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := s.TelemetryStats(); !ok {
		t.Fatal("missing initial telemetry")
	}
	s.writeStallBegin(pebble.WriteStallBeginInfo{Reason: "testing"})
	defer s.writeStallEnd()
	c := s.compactionControl
	for _, mu := range []*sync.Mutex{&c.mu, &c.pacer.mu, &c.flushPacer.mu, &s.stallMu, &s.coldPack.mu, &s.relayout.guard.mu, &s.relayout.reclaim.mu, &s.sidecars.mu} {
		mu.Lock()
		type observation struct {
			stats Stats
			ok    bool
		}
		done := make(chan observation, 1)
		go func() {
			stats, _, ok := s.TelemetryStats()
			done <- observation{stats, ok}
		}()
		select {
		case got := <-done:
			mu.Unlock()
			if !got.ok || got.stats.CompactionRate != 12345 || got.stats.WriteStalls != 1 {
				t.Fatalf("busy control snapshot: available=%v rate=%d stalls=%d", got.ok, got.stats.CompactionRate, got.stats.WriteStalls)
			}
		case <-time.After(time.Second):
			mu.Unlock()
			<-done
			t.Fatal("telemetry waited for control mutex")
		}
	}
	if _, _, ok := s.TelemetryStats(); !ok {
		t.Fatal("partial try-lock acquisition leaked locks")
	}
}

func TestTelemetryDoesNotEnterPebble(t *testing.T) {
	s, err := Open("store", Options{fs: vfs.NewMem(), CacheSize: 1 << 20, MemTableSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// A direct Pebble call after Close panics. The published background sample
	// must remain independently readable; no database/cache access is needed.
	if _, _, ok := s.TelemetryStats(); !ok {
		t.Fatal("missing cached backend sample")
	}
}
