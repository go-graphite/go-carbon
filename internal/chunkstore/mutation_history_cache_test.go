package chunkstore

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

// DisableMutationHistoryCacheForTest restores the original Pebble reads. Call
// immediately after Open, before starting metric writes.
func (s *Store) DisableMutationHistoryCacheForTest() { s.absentMutationHistory = nil }

func TestMutationHistoryCacheIdentityAndEviction(t *testing.T) {
	c := newMutationHistoryCache(0, mutationHistoryShards*mutationHistorySlotBytes)
	m := Metadata{ID: 123, Generation: 2}
	c.remember(m)
	otherID := Metadata{ID: m.ID + 1, Generation: m.Generation}
	otherGeneration := Metadata{ID: m.ID, Generation: m.Generation + mutationHistoryShards}
	if !c.contains(m) || c.contains(otherID) || c.contains(otherGeneration) {
		t.Fatal("cache did not distinguish exact identities")
	}
	c.remember(otherGeneration) // Same slot, even though its generation differs.
	if c.contains(m) || !c.contains(otherGeneration) {
		t.Fatal("replaced page was still trusted")
	}
	c.forget(m)
	if !c.contains(otherGeneration) {
		t.Fatal("invalidation removed the occupant of a colliding slot")
	}
	c.forget(otherGeneration)
	if c.contains(otherGeneration) {
		t.Fatal("forgotten miss was still trusted")
	}
}

// spec: A mutation-history miss cache funded for 2 slots per shard never grows a shard beyond 2 slots.
func TestPerfMutationHistoryCacheWatermarkAndGrowth(t *testing.T) {
	opts := Options{fs: vfs.NewMem()}
	s, _ := openTestStore(t, "/store", opts)
	const high = 300_000_000
	if err := s.db.Set(sequenceKey(), uint64Bytes(high), pebble.Sync); err != nil {
		t.Fatal(err)
	}
	closeTestStore(t, s)
	s, _ = openTestStore(t, "/store", opts)
	defer closeTestStore(t, s)
	if c := s.absentMutationHistory; len(c.shards[0].pages) != mutationHistorySlotsForID(high, c.maxSlots) {
		t.Fatal("open did not size the cache from the persisted watermark")
	}

	const budget = 2 * mutationHistoryShards * mutationHistorySlotBytes
	c := newMutationHistoryCache(0, budget)
	m := Metadata{ID: 1, Generation: 1}
	newer := Metadata{ID: m.ID + mutationHistoryIDsPerSlot, Generation: m.Generation}
	c.remember(m)
	c.remember(newer)
	shard, _ := c.shard(m)
	if len(shard.pages) != 2 || !c.contains(m) || !c.contains(newer) {
		t.Fatal("growing the shard lost a miss within the new capacity")
	}
	c.remember(Metadata{ID: math.MaxUint64, Generation: 1})
	last, _ := c.shard(Metadata{ID: math.MaxUint64, Generation: 1})
	if len(last.pages) != 2 {
		t.Fatal("growth exceeded the memory budget")
	}
	if newMutationHistoryCache(0, mutationHistoryShards*mutationHistorySlotBytes-1) != nil {
		t.Fatal("cache allocated without budget for one slot per shard")
	}
	c.reset()
	if c.contains(m) || c.contains(newer) {
		t.Fatal("reset retained misses after growth")
	}
}

// spec: Four indexed mutation-history lookups with a repeated committed miss make 3 Pebble reads and 1 cache hit.
func TestPerfMutationHistoryCacheIndexedBatch(t *testing.T) {
	s, _ := openTestStore(t, "/store", Options{fs: vfs.NewMem()})
	defer closeTestStore(t, s)
	m := createTestMetric(t, s, "proof.indexed")
	unlock := s.lockMetric(m.Name)
	defer unlock()

	b := s.db.NewIndexedBatch()
	defer b.Close()
	h, err := s.readMutationHistoryForWrite(b, m)
	if err != nil || h.Version != 0 || !s.absentMutationHistory.contains(m) {
		t.Fatalf("initial read did not cache the committed miss: %+v, %v", h, err)
	}

	h, err = s.readMutationHistoryForWrite(b, m)
	if err != nil || h.Version != 0 {
		t.Fatalf("cached read: %+v, %v", h, err)
	}

	history := mutationHistory{Version: 1, Floor: m.Revision, Head: m.Revision}
	data, err := json.Marshal(history)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Set(mutationKey(m), data, nil); err != nil {
		t.Fatal(err)
	}
	h, err = s.readMutationHistoryForWrite(b, m)
	if err != nil || h.Version != 1 {
		t.Fatalf("history staged in indexed batch was hidden by a cached miss: %+v, %v", h, err)
	}
	if err := s.stageMutationHistoryFrom(b, m, h, nil, true); err != nil {
		t.Fatal(err)
	}
	if s.absentMutationHistory.contains(m) {
		t.Fatal("miss survived staging a proof history")
	}
	if err := b.Delete(mutationKey(m), nil); err != nil {
		t.Fatal(err)
	}
	h, err = s.readMutationHistoryForWrite(b, m)
	if err != nil || h.Version != 0 || s.absentMutationHistory.contains(m) {
		t.Fatalf("uncommitted tombstone populated the miss cache: %+v, %v", h, err)
	}
	if stats := s.ProofStats(); stats.HistoryCacheHits != 1 || stats.HistoryPebbleReads != 3 {
		t.Fatalf("expected one cache hit and three Pebble reads, got %+v", stats)
	}
}
