package chunkstore

import (
	"encoding/binary"
	"fmt"

	"github.com/cockroachdb/pebble"
)

// SeedOnlineOrphansForTest models the historical lost-catalog-reference leak.
// This helper is linked only into tests, including the external codec oracle.
func (s *Store) SeedOnlineOrphansForTest(ids []uint64) error {
	b := s.db.NewBatch()
	defer b.Close()
	data := make([]byte, 64<<10)
	random := uint64(123)
	for i := range data {
		random ^= random << 13
		random ^= random >> 7
		random ^= random << 17
		data[i] = byte(random)
	}
	for _, id := range ids {
		if err := b.Delete(catalogKey(fmt.Sprintf("seed.%03d", id-1)), nil); err != nil {
			return err
		}
		key := binary.BigEndian.AppendUint64([]byte("u"), id)
		if err := b.Set(append(key, []byte("orphan")...), data, nil); err != nil {
			return err
		}
	}
	if err := b.Commit(pebble.Sync); err != nil {
		return err
	}
	if err := s.db.Flush(); err != nil {
		return err
	}
	return s.db.Compact([]byte("a"), []byte("z"), true)
}
