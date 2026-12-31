// Package v2daemon runs the exclusive owner of a native archive.
package v2daemon

import (
	"context"
	"errors"
	"iter"
	"os"
	"sync"
	"sync/atomic"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2recv"
)

// Store coordinates recovery, application commits and shutdown.
type Store struct {
	writer  *v2core.Writer
	mu      sync.Mutex
	closing atomic.Bool

	listenMu   sync.Mutex
	receiver   *v2recv.Server
	intakeRoot *os.Root
	intakeErr  error
	closeErr   error
	closed     bool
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
	if s.intakeErr != nil {
		return v2core.L0Stats{}, s.intakeErr
	}
	return s.writer.Apply(ctx, rows)
}

// Close stops admission, drains any application in progress and releases the
// root. Concurrent calls return the same close result.
func (s *Store) Close() error {
	s.closing.Store(true)
	s.listenMu.Lock()
	defer s.listenMu.Unlock()
	if s.closed {
		return s.closeErr
	}
	if s.receiver != nil {
		s.closeErr = errors.Join(s.receiver.Close(), s.intakeRoot.Close())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeErr = errors.Join(s.closeErr, s.writer.Close())
	s.closed = true
	return s.closeErr
}
