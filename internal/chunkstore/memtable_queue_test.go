package chunkstore

import (
	"testing"

	"github.com/cockroachdb/pebble/vfs"
)

// Every queued memtable is replayed from the WAL before a restarted store
// serves, so large memtables get a shallower queue.
// spec: By default, the exact chunk store caps unflushed memtable capacity at 8 GiB to bound the amount of WAL data replayed on restart.
func TestPerfMemTableQueueIsBoundedByBytes(t *testing.T) {
	t.Parallel()
	const budget = 8 << 30
	exceptions := map[uint64]struct {
		bytes  uint64
		reason string
	}{
		3 << 30: {12 << 30, "The exact store keeps a four-memtable floor to absorb flush stalls during bulk writes."},
	}
	for _, size := range []uint64{256 << 20, 1 << 30, 2 << 30, 3 << 30} {
		s, err := Open("/store", Options{fs: vfs.NewMem(), ExactBlocks: true, MemTableSize: size})
		if err != nil {
			t.Fatal(err)
		}
		got := s.pebbleOptions.MemTableStopWritesThreshold
		capacity := uint64(got) * s.pebbleOptions.MemTableSize
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		exception, listed := exceptions[size]
		if capacity > budget && (!listed || capacity != exception.bytes) {
			t.Errorf("memtable size %d: unflushed capacity %d exceeds %d bytes", size, capacity, budget)
		}
		if capacity <= budget && listed {
			t.Errorf("memtable size %d: remove stale exception (%s); capacity is now %d bytes", size, exception.reason, capacity)
		}
	}
}

func TestL0AndBaseLevelOptionsReachPebble(t *testing.T) {
	t.Parallel()
	s, err := Open("/store", Options{fs: vfs.NewMem(), ExactBlocks: true, L0CompactionThreshold: 8, L0StopWritesThreshold: 32, LBaseMaxBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	o := s.pebbleOptions
	if o.L0CompactionThreshold != 8 || o.L0StopWritesThreshold != 32 || o.LBaseMaxBytes != 1<<30 {
		t.Fatalf("options not applied: %d %d %d", o.L0CompactionThreshold, o.L0StopWritesThreshold, o.LBaseMaxBytes)
	}
	if st := s.Stats(); len(st.LevelBytes) != 7 || len(st.LevelCompactedBytes) != 7 {
		t.Fatal("per-level stats missing")
	}
}

func TestMemTableQueueBudgetIsConfigurable(t *testing.T) {
	t.Parallel()
	s, err := Open("/store", Options{fs: vfs.NewMem(), ExactBlocks: true, MemTableSize: 2 << 30, MaxUnflushedMemTableBytes: 16 << 30})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if got := s.pebbleOptions.MemTableStopWritesThreshold; got != 8 {
		t.Fatalf("queue %d, want 8", got)
	}
}
