package chunkstore

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/rand"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

// By default, an exact chunk store with a 2–3 GiB memtable targets at most 192 SSTs per memtable of data at levels 0 and 1, with no target larger than one thirty-second of the memtable.
func TestPerfTableSizeDefaultsAndOverrides(t *testing.T) {
	for _, size := range []uint64{2 << 30, 3 << 30} {
		store, err := Open("store", Options{fs: vfs.NewMem(), ExactBlocks: true, MemTableSize: size})
		if err != nil {
			t.Fatal(err)
		}
		options := store.pebbleOptions
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
		for _, level := range []int{0, 1} {
			target := options.Level(level).TargetFileSize
			if target <= 0 || 192*uint64(target) < size || uint64(target) > size/32 {
				t.Errorf("memtable %d: L%d target %d bytes exceeds the file-count or overlap budget", size, level, target)
			}
		}
	}
	for _, tc := range []struct {
		name       string
		options    Options
		l0, l1, l6 int64
	}{
		{"explicit", Options{ExactBlocks: true, MemTableSize: 2 << 30, TargetFileSize: 8 << 20}, 8 << 20, 8 << 20, 8 << 20},
		{"l0 override", Options{ExactBlocks: true, MemTableSize: 2 << 30, TargetFileSize: 8 << 20, L0TargetFileSize: 2 << 20}, 2 << 20, 8 << 20, 8 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.options.fs = vfs.NewMem()
			s, err := Open("store", tc.options)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			o := s.pebbleOptions
			if o.Level(0).TargetFileSize != tc.l0 || o.Level(1).TargetFileSize != tc.l1 || o.Level(6).TargetFileSize != tc.l6 {
				t.Fatalf("table sizes %d/%d/%d, want %d/%d/%d", o.Level(0).TargetFileSize, o.Level(1).TargetFileSize, o.Level(6).TargetFileSize, tc.l0, tc.l1, tc.l6)
			}
		})
	}
}

// Exercise the actual flush splitter with the same encoded points, then
// compare every stored byte before and after compaction. Random point bits
// keep compression from hiding the file-count difference.
func TestLargeMemtableTablesPreserveEncodedPoints(t *testing.T) {
	t.Parallel()
	// The defaults are checked above. A smaller explicit target exercises
	// the same flush split with fewer blocks to encode and read back.
	const smallTarget = 256 << 10
	var stores []*Store
	for _, target := range []int64{smallTarget, 0} {
		s, err := Open("store", Options{fs: vfs.NewMem(), ExactBlocks: true, MemTableSize: 1 << 30, L0TargetFileSize: target, LBaseMaxBytes: 1 << 30, L0CompactionThreshold: 100, L0StopWritesThreshold: 200})
		if err != nil {
			t.Fatal(err)
		}
		stores = append(stores, s)
		defer s.Close()
	}
	rng := rand.New(rand.NewSource(7))
	const count = 1024
	expected := make([][]byte, count)
	key := make([]byte, 9)
	key[0] = 'x'
	for i := range count {
		var c chunk
		for j := range chunkSlots {
			c.set(j, Point{Timestamp: 1700000000 + int64(j)*60, Value: math.Float64frombits(rng.Uint64())})
		}
		expected[i] = encodeExactChunk(&c)
		binary.BigEndian.PutUint64(key[1:], uint64(i))
		for _, s := range stores {
			if err := s.db.Set(key, expected[i], pebble.NoSync); err != nil {
				t.Fatal(err)
			}
		}
	}
	files := make([]int, 2)
	for i, s := range stores {
		if err := s.db.Flush(); err != nil {
			t.Fatal(err)
		}
		tables, err := s.db.SSTables()
		if err != nil {
			t.Fatal(err)
		}
		files[i] = len(tables[0])
	}
	if files[1] == 0 || files[1]*2 > files[0] {
		t.Fatalf("larger tables did not reduce flush files: %v", files)
	}
	t.Logf("flush files: small target=%d, scaled=%d", files[0], files[1])
	check := func() {
		for i, want := range expected {
			binary.BigEndian.PutUint64(key[1:], uint64(i))
			for _, s := range stores {
				got, closer, err := s.db.Get(key)
				if err != nil {
					t.Fatal(err)
				}
				same := bytes.Equal(want, got)
				closer.Close()
				if !same {
					t.Fatalf("encoded point bytes changed at %d", i)
				}
			}
		}
	}
	check()
	for _, s := range stores {
		if err := s.db.Compact([]byte("x"), []byte("y"), false); err != nil {
			t.Fatal(err)
		}
	}
	check()
}
