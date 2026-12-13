// Package v2daemon runs the exclusive owner of a native archive.
package v2daemon

import (
	"context"
	"iter"
	"os"
	"sync"
	"sync/atomic"

	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// Store coordinates recovery, application commits and shutdown.
type Store struct {
	writer  *v2core.Writer
	mu      sync.Mutex
	closing atomic.Bool
}

// Open recovers the committed archive and pending runs before returning.
func Open(ctx context.Context, root string) (*Store, error) {
	writer, err := v2core.OpenWriter(ctx, root)
	if err != nil {
		return nil, err
	}
	return &Store{writer: writer}, nil
}

// Apply durably commits one application of policy-bound named archive rows.
// The input iterator runs synchronously and must finish without calling back
// into the store. A successful return is the application acknowledgement.
func (s *Store) Apply(ctx context.Context, rows iter.Seq2[v2part.Row, error]) (v2core.L0Stats, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing.Load() {
		return v2core.L0Stats{}, os.ErrClosed
	}
	return s.writer.Apply(ctx, rows)
}

// Close stops admission, drains any application in progress and releases the
// root. Concurrent calls return the same close result.
func (s *Store) Close() error {
	s.closing.Store(true)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writer.Close()
}
