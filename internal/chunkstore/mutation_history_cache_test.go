package chunkstore

import (
	"encoding/json"
	"testing"

	"github.com/cockroachdb/pebble/vfs"
)

// DisableMutationHistoryCacheForTest restores the original Pebble reads. Call
// immediately after Open, before starting metric writes.
func (s *Store) DisableMutationHistoryCacheForTest() { s.absentMutationHistory = nil }

func TestMutationHistoryCacheIdentityAndEviction(t *testing.T) {
	c := new(mutationHistoryCache)
	m := Metadata{ID: 123, Generation: 2}
	c.remember(m)
	otherID := Metadata{ID: m.ID + 1, Generation: m.Generation}
	otherGeneration := Metadata{ID: m.ID, Generation: m.Generation + mutationHistoryShards*mutationHistorySlots}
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

func TestMutationHistoryCacheIndexedBatch(t *testing.T) {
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
}
