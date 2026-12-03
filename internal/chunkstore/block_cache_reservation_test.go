package chunkstore

import (
	"bytes"
	"runtime"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/cockroachdb/pebble/vfs"
)

func TestBlockCacheShardReservationWiring(t *testing.T) {
	dir := t.TempDir()
	opts := Options{ExactBlocks: true, CacheSize: 2 << 30, MemTableSize: 64 << 20}
	for _, mode := range []string{"writer", "read-only", "explicit"} {
		opts.ReadOnly = mode == "read-only"
		opts.CacheShards = 0
		reserved := int64(17 * 64 << 20) // 16 queued memtables and one recycled arena.
		want := exactBlockCacheShards(1792<<20, runtime.GOMAXPROCS(0), reserved)
		if mode == "explicit" {
			opts.CacheShards = 13
			want = 13
		}
		s, err := Open(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		if s.cacheShards != want {
			t.Errorf("%s: cache shards=%d, want %d", mode, s.cacheShards, want)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// A real SST block fits the nominal shard but not its post-reservation budget.
// Reserving memory must not turn a previously cacheable block into a permanent
// miss under the automatic shard policy. Check returned bytes in both arms.
func TestBlockCacheRetainsBlockAfterMemTableReservation(t *testing.T) {
	fs := vfs.NewMem()
	f, err := fs.Create("/block.sst")
	if err != nil {
		t.Fatal(err)
	}
	value := bytes.Repeat([]byte("cache reservation fixture"), 140000) // 3.3 MiB.
	w := sstable.NewWriter(objstorageprovider.NewFileWritable(f), sstable.WriterOptions{Compression: sstable.NoCompression})
	if err := w.Set([]byte("key"), value); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	const total, primary, reserved = int64(64 << 20), int64(56 << 20), int64(32 << 20)
	for _, adjusted := range []bool{false, true} {
		t.Run(map[bool]string{false: "nominal-budget", true: "usable-budget"}[adjusted], func(t *testing.T) {
			c := pebble.NewCacheWithShards(primary, 14)
			if adjusted {
				c.Unref()
				var ranges *pebble.Cache
				c, ranges, _ = newExactBlockCaches(total, 0, reserved)
				defer ranges.Unref()
			}
			defer c.Unref()
			release := c.Reserve(int(reserved))
			defer release()
			f, err := fs.Open("/block.sst")
			if err != nil {
				t.Fatal(err)
			}
			readable, err := sstable.NewSimpleReadable(f)
			if err != nil {
				t.Fatal(err)
			}
			r, err := sstable.NewReader(readable, sstable.ReaderOptions{Cache: c})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			read := func() {
				it, err := r.NewIter(nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				k, v := it.First()
				if k == nil || string(k.UserKey) != "key" || !bytes.Equal(v.InPlaceValue(), value) {
					t.Error("SST value changed")
				}
				if err := it.Close(); err != nil {
					t.Fatal(err)
				}
			}
			read()
			before := c.Metrics()
			for i := 0; i < 4; i++ {
				read()
			}
			misses := c.Metrics().Misses - before.Misses
			if adjusted && misses != 0 {
				t.Fatalf("reserved cache failed to retain block: %d misses", misses)
			}
			if !adjusted && misses != 4 {
				t.Fatalf("fixture did not reproduce rejected block: %d misses", misses)
			}
		})
	}
}
