package chunkstore

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"runtime"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/vfs"
)

// nativeBatchingKeys models a converted range: every name has history in the
// shared bucket 0 and a few blocks in sparse hourly buckets.
func nativeBatchingKeys(names, hours int) [][]RelayoutKV {
	out := make([][]RelayoutKV, names)
	for i := range out {
		var keys []RelayoutKV
		buckets := []uint32{0, uint32(1 + (i*7)%hours), uint32(1 + (i*13+5)%hours)}
		if buckets[2] < buckets[1] {
			buckets[1], buckets[2] = buckets[2], buckets[1]
		}
		if buckets[1] == buckets[2] {
			buckets = buckets[:2]
		}
		for _, bucket := range buckets {
			for g := range 3 {
				suffix := binary.BigEndian.AppendUint32([]byte("fc"), uint32(g))
				value := bytes.Repeat([]byte{byte(i), byte(bucket), byte(g)}, 400+i%300)
				keys = append(keys, RelayoutKV{ContinuationBucketKey(bucket, suffix), value})
			}
		}
		out[i] = keys
	}
	return out
}

// Shared namespaces stay in one table across names, sparse namespaces are
// evicted least-recently-written first, and calls are bounded by table count.
// The stored keys and values are identical to the previous table shape.
func TestNativeTableBatchingSharedNamespaces(t *testing.T) {
	const names, hours = 160, 40
	ranges := nativeBatchingKeys(names, hours)
	run := func(limits nativeTableLimits) (*Store, []NativeSSTReceipt, uint64) {
		s, _ := openTestStore(t, t.TempDir(), Options{fs: nativeTestDiskFS{vfs.Default}, ExactBlocks: true, TimeBuckets: true, CacheSize: 1 << 20, MemTableSize: 1 << 20})
		t.Cleanup(func() { closeTestStore(t, s) })
		s.StopBackground()
		s.nativeLimits = limits
		tables, err := s.newNativeTables(strings.Repeat("d", 64), 1)
		if err != nil {
			t.Fatal(err)
		}
		defer s.fs.RemoveAll(tables.directory)
		for i, keys := range ranges {
			for _, kv := range keys {
				if err := tables.add(context.Background(), Metadata{ID: uint64(1000 + i), Generation: 1, Continuation: true}, kv); err != nil {
					t.Fatal(err)
				}
				if len(tables.writers) > limits.writers {
					t.Fatalf("%d open writers, limit %d", len(tables.writers), limits.writers)
				}
			}
		}
		if err := tables.close(); err != nil {
			t.Fatal(err)
		}
		if err := s.ingestNativeFiles(context.Background(), tables.paths); err != nil {
			t.Fatal(err)
		}
		receipts, err := tables.receipts()
		if err != nil {
			t.Fatal(err)
		}
		return s, receipts, s.nativeCounters.ingestCalls.Load()
	}
	historyTables := func(receipts []NativeSSTReceipt) (n int) {
		for _, r := range receipts {
			if r.Namespace == "7400000000" {
				n++
			}
		}
		return n
	}
	legacy, legacyReceipts, legacyCalls := run(legacyNativeTableLimits)
	limits := defaultNativeTableLimits
	limits.ingestFiles = 16
	batched, batchedReceipts, batchedCalls := run(limits)
	legacyTables, batchedTables := len(legacyReceipts), len(batchedReceipts)
	t.Logf("tables %d -> %d, ingest calls %d -> %d", legacyTables, batchedTables, legacyCalls, batchedCalls)
	// Exactly one table per namespace: bucket 0 plus each hourly bucket.
	if batchedTables > hours+1 || historyTables(batchedReceipts) != 1 {
		t.Fatalf("tables were not batched: %d (legacy %d)", batchedTables, legacyTables)
	}
	// A small LRU cache still keeps the shared history bucket in one table.
	lru := limits
	lru.writers = 8
	_, lruReceipts, _ := run(lru)
	if historyTables(lruReceipts) != 1 || historyTables(legacyReceipts) < 10 {
		t.Fatalf("history tables: lru %d, legacy %d", historyTables(lruReceipts), historyTables(legacyReceipts))
	}
	if want := uint64((batchedTables + 15) / 16); batchedCalls != want {
		t.Fatalf("ingest calls %d, want %d", batchedCalls, want)
	}
	a, err := legacy.db.NewIter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := batched.db.NewIter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	count := 0
	for av, bv := a.SeekGE([]byte{continuationBucketKeyPrefix}), b.SeekGE([]byte{continuationBucketKeyPrefix}); av || bv; av, bv = a.Next(), b.Next() {
		if av != bv || !bytes.Equal(a.Key(), b.Key()) || !bytes.Equal(a.Value(), b.Value()) {
			t.Fatalf("stored bytes differ after %d keys at %x / %x", count, a.Key(), b.Key())
		}
		count++
	}
	if a.Error() != nil || b.Error() != nil {
		t.Fatal(a.Error(), b.Error())
	}
	var want int
	for _, keys := range ranges {
		want += len(keys)
	}
	if count < want {
		t.Fatal(fmt.Sprintf("read %d keys, want at least %d", count, want))
	}
}

// A size budget splits one call even when the table count allows more.
func TestNativeIngestByteBudget(t *testing.T) {
	s, _ := openTestStore(t, t.TempDir(), Options{fs: nativeTestDiskFS{vfs.Default}, ExactBlocks: true, TimeBuckets: true, CacheSize: 1 << 20, MemTableSize: 1 << 20})
	defer closeTestStore(t, s)
	s.StopBackground()
	s.nativeLimits = defaultNativeTableLimits
	s.nativeLimits.tableBytes, s.nativeLimits.ingestBytes = 1<<20, 3<<20
	tables, err := s.newNativeTables(strings.Repeat("e", 64), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer s.fs.RemoveAll(tables.directory)
	value := make([]byte, 4096)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range 2560 {
		for j := range value {
			value[j] = byte(rng.Uint32())
		} // 10 MiB in one namespace: about ten 1 MiB tables
		if err := tables.add(context.Background(), Metadata{ID: 1, Generation: 1}, RelayoutKV{binary.BigEndian.AppendUint32([]byte("fc"), uint32(i)), value}); err != nil {
			t.Fatal(err)
		}
	}
	if err := tables.close(); err != nil {
		t.Fatal(err)
	}
	if err := s.ingestNativeFiles(context.Background(), tables.paths); err != nil {
		t.Fatal(err)
	}
	calls := s.nativeCounters.ingestCalls.Load()
	if len(tables.paths) < 9 || calls < 3 || calls > uint64(len(tables.paths)+2)/3+1 {
		t.Fatalf("%d tables in %d calls", len(tables.paths), calls)
	}
}

// A full writer cache stays within a small, fixed heap allowance.
func TestNativeTableWriterCacheMemory(t *testing.T) {
	s, _ := openTestStore(t, t.TempDir(), Options{fs: nativeTestDiskFS{vfs.Default}, ExactBlocks: true, TimeBuckets: true, CacheSize: 1 << 20, MemTableSize: 1 << 20})
	defer closeTestStore(t, s)
	s.StopBackground()
	tables, err := s.newNativeTables(strings.Repeat("f", 64), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer s.fs.RemoveAll(tables.directory)
	defer tables.close()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	value := bytes.Repeat([]byte{1}, 64)
	writers := tables.limits.writers
	for bucket := range writers {
		kv := RelayoutKV{ContinuationBucketKey(uint32(bucket), []byte("fc\x00\x00\x00\x00")), value}
		if err := tables.add(context.Background(), Metadata{ID: 1, Generation: 1, Continuation: true}, kv); err != nil {
			t.Fatal(err)
		}
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	if len(tables.writers) != writers {
		t.Fatalf("%d open writers, want %d", len(tables.writers), writers)
	}
	delta := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	t.Logf("%d open native tables retain %d heap bytes", writers, delta)
	if delta > 128<<20 {
		t.Fatalf("%d open tables retain %d heap bytes", writers, delta)
	}
}
