package chunkstore

import (
	"context"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
)

func TestBlockLoadConcurrency(t *testing.T) {
	for _, limit := range []int{0, 1, 64} {
		s, err := Open("/store", Options{fs: vfs.NewMem(), MemTableSize: 1 << 20, BlockLoadConcurrency: limit})
		if err != nil {
			t.Fatal(err)
		}
		gate := s.blockLoadSlots
		want := blockLoadConcurrency(limit)
		if got := s.Stats().BlockLoadCapacity; got != want {
			t.Fatalf("capacity %d, want %d", got, want)
		}
		if !gate.TryAcquire(want) || gate.TryAcquire(1) {
			t.Fatal("initial budget not enforced")
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		t.Cleanup(cancel)
		done := make(chan error, 1)
		go func() { done <- gate.Acquire(ctx, 1) }()
		for gate.Stats().NumHadToWait == 0 {
			if ctx.Err() != nil {
				t.Fatal("waiter did not queue")
			}
			runtime.Gosched()
		}
		if err := s.SetBlockLoadConcurrency(int(want) + 1); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("capacity increase did not wake queued load")
		}
		cancel()
		if s.blockLoadSlots != gate {
			t.Fatal("reload replaced admission gate")
		}
		if err := s.SetBlockLoadConcurrency(1); err != nil {
			t.Fatal(err)
		}
		if gate.TryAcquire(1) {
			t.Fatal("shrink admitted above budget")
		}
		gate.Release(want + 1)
		if !gate.TryAcquire(1) || gate.TryAcquire(1) {
			t.Fatal("shrunken budget not enforced")
		}
		gate.Release(1)
		if err := s.SetBlockLoadConcurrency(0); err != nil {
			t.Fatal(err)
		}
		if got := gate.Stats().Capacity; got != blockLoadConcurrency(0) {
			t.Fatalf("default capacity %d", got)
		}
		for _, bad := range []int{-1, 1025} {
			if s.SetBlockLoadConcurrency(bad) == nil {
				t.Fatal("invalid capacity accepted")
			}
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for _, bad := range []int{-1, 1025} {
		if _, err := Open("/store", Options{fs: vfs.NewMem(), BlockLoadConcurrency: bad}); err == nil {
			t.Fatal("invalid initial capacity accepted")
		}
	}
}

// GOMAXPROCS is process-wide, so these cases must remain sequential.
// spec: Automatic chunk block loading provides at least one slot per two execution threads up to its 256-load ceiling, without oversubscribing threads on hosts with at least 16 execution threads.
func TestPerfBlockLoadAutomaticConcurrency(t *testing.T) {
	previous := runtime.GOMAXPROCS(0)
	defer runtime.GOMAXPROCS(previous)
	for _, threads := range []int{1, 16, 32, 64, 192, 256, 512} {
		t.Run(fmt.Sprint(threads), func(t *testing.T) {
			runtime.GOMAXPROCS(threads)
			s, err := Open("/store", Options{fs: vfs.NewMem(), MemTableSize: 1 << 20})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			lower := int64(min(256, (threads+1)/2))
			upper := int64(min(256, max(16, threads)))
			if got := s.Stats().BlockLoadCapacity; got < lower || got > upper {
				t.Fatalf("%d threads: block load capacity %d outside [%d, %d]", threads, got, lower, upper)
			}
			gate := s.blockLoadSlots
			if err := s.SetBlockLoadConcurrency(7); err != nil {
				t.Fatal(err)
			}
			if got := s.BlockLoadConcurrency(); got != 7 {
				t.Fatalf("override capacity %d", got)
			}
			runtime.GOMAXPROCS(48)
			if got := s.BlockLoadConcurrency(); got != 7 {
				t.Fatalf("override changed with CPUs: %d", got)
			}
			if err := s.SetBlockLoadConcurrency(0); err != nil {
				t.Fatal(err)
			}
			if s.blockLoadSlots != gate || s.BlockLoadConcurrency() < 24 || s.BlockLoadConcurrency() > 48 {
				t.Fatalf("automatic reload did not resize the existing gate: %d", s.BlockLoadConcurrency())
			}
		})
	}
}
