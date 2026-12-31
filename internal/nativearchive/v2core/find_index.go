package v2core

import (
	"context"
	"errors"
	"maps"
	"os"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2index"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// FindIndex builds or reuses the name projection of this snapshot's packed
// dictionary. The result holds its own storage and does not pin the owner.
func (s *Snapshot) FindIndex(ctx context.Context) (*v2index.Snapshot, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.owner == nil {
		return nil, os.ErrClosed
	}
	packed := s.view.packed
	if packed == nil {
		return nil, errors.New("native Find requires a packed dictionary")
	}
	return v2index.Open(ctx, s.owner.root, packed.header.DictionarySHA256, packed.header.Names,
		v2part.MaxNameBytes, maps.Keys(packed.byName))
}
