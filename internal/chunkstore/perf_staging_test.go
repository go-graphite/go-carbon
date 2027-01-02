package chunkstore

import (
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

// spec: The first ordered SST read warms the ordinary block cache, adding more than 0 bytes without a separate enable step.
func TestPerfRecoveryWarmsBlockCache(t *testing.T) {
	store, _ := openTestStore(t, "/store", Options{fs: vfs.NewMem(), CacheSize: 1 << 20, MemTableSize: 1 << 20})
	defer closeTestStore(t, store)
	store.StopBackground()
	key, value := []byte("recovery-data"), []byte("retained block")
	if err := store.db.Set(key, value, pebble.Sync); err != nil {
		t.Fatal(err)
	}
	if err := store.db.Flush(); err != nil {
		t.Fatal(err)
	}
	before := store.db.Metrics().BlockCache.Size
	iter, err := store.db.NewIter(&pebble.IterOptions{LowerBound: key, UpperBound: []byte("recovery-datb")})
	if err != nil {
		t.Fatal(err)
	}
	defer iter.Close()
	if !iter.First() || string(iter.Value()) != string(value) {
		t.Fatalf("ordered recovery read failed: %v", iter.Error())
	}
	if after := store.db.Metrics().BlockCache.Size; after <= before {
		t.Fatalf("block cache grew from %d to %d bytes", before, after)
	}
}

// spec: Native history staging splits 4 KiB entries into WAL batches of at most 16 KiB, without ingesting an SST.
func TestPerfNativeStageWALBytes(t *testing.T) {
	store, _ := openTestStore(t, "/store", Options{fs: vfs.NewMem(), MemTableSize: 1 << 20})
	defer closeTestStore(t, store)
	tables, err := store.newNativeTables(strings.Repeat("c", 64), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer tables.close()
	defer store.fs.RemoveAll(tables.directory)
	value := make([]byte, 4<<10)
	meta := Metadata{ID: 1, Generation: 1, Continuation: true}
	for index := range 7 {
		key := ContinuationBucketKey(0, binary.BigEndian.AppendUint32(nil, uint32(index)))
		if err := tables.add(t.Context(), meta, RelayoutKV{key, value}); err != nil {
			t.Fatal(err)
		}
	}
	if err := tables.close(); err != nil {
		t.Fatal(err)
	}
	var batches []uint64
	var staged uint64
	store.nativeTestHook = func(stage string) error {
		if stage == "native-stage-batch" {
			total := store.NativeStats().StageBytes
			batches = append(batches, total-staged)
			staged = total
		}
		return nil
	}
	if err := tables.stage(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(batches) != 3 || store.db.Metrics().Ingest.Count != 0 {
		t.Fatalf("expected three WAL commits and no SST ingests, got %v", batches)
	}
	for _, size := range batches {
		if size > 16<<10 {
			t.Fatalf("WAL batch committed %d bytes", size)
		}
	}
}

// spec: Bulk history staging uses 1 WAL commit for 2 two-KiB values and 2 commits for 6, with an 8 KiB batch limit and 0 SST ingests.
func TestPerfTransferStageWALBytes(t *testing.T) {
	for _, fixture := range []struct{ entries, commits int }{{2, 1}, {6, 2}} {
		store, _ := openTestStore(t, "/store", Options{fs: vfs.NewMem(), MemTableSize: 1 << 20})
		t.Cleanup(func() { closeTestStore(t, store) })
		var keys []RelayoutKV
		value := make([]byte, 2<<10)
		for index := range fixture.entries {
			keys = append(keys, RelayoutKV{[]byte(fmt.Sprintf("private.%02d", index)), value})
		}
		staged := &transferStage{keys: keys, capture: func([]byte, []byte) error { return nil }, verify: func(_ context.Context) error { return nil }}
		var previous uint64
		store.nativeTestHook = func(stage string) error {
			if stage == "transfer-stage-batch" {
				total := store.transferBatchStats.bytes.Load()
				if size := total - previous; size > 8<<10 {
					return fmt.Errorf("WAL batch committed %d bytes", size)
				}
				previous = total
			}
			return nil
		}
		if err := store.stageTransferData(t.Context(), staged, len(keys)); err != nil {
			t.Fatal(err)
		}
		if got := store.transferBatchStats.commits.Load(); got != uint64(fixture.commits) || store.db.Metrics().Ingest.Count != 0 {
			t.Fatalf("staging %d values committed %d batches with %d SST ingests", len(keys), got, store.db.Metrics().Ingest.Count)
		}
	}
}

// spec: Online orphan reclamation pauses at 1 GiB of compaction debt on an empty LSM, not at 1 GiB minus 1 byte.
func TestPerfOnlineReclaimDebtFloor(t *testing.T) {
	metrics := &pebble.Metrics{}
	metrics.Compact.EstimatedDebt = (1 << 30) - 1
	if onlineReclaimPressure(metrics, 12) {
		t.Fatal("reclaim paused before the debt floor")
	}
	metrics.Compact.EstimatedDebt++
	if !onlineReclaimPressure(metrics, 12) {
		t.Fatal("reclaim did not pause at the debt floor")
	}
}
