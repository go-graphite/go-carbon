// Package v2core opens offline native owners for inventory, archive reads and
// explicit replay of pending archive rows.
package v2core

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/go-graphite/go-carbon/internal/partsformat"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// ErrNoCatalog means no committed archive catalog is present at the root.
var ErrNoCatalog = errors.New("no committed native catalog")

// Engine holds the offline owner lock and the verified part descriptors.
// Use Snapshot to read the catalog and its rows.
type Engine struct {
	path    string
	root    *os.Root
	lock    *os.File
	parts   []part
	byScope map[v2part.Scope]int
	names   map[nameID]string
	packed  *packedCatalog

	catalogOwner string
	meta         catalog
	pending      pendingView
	l0Stats      L0Stats

	mu        sync.Mutex
	closing   bool
	readers   sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

// OpenReadOnly opens a committed native root without creating, repairing or
// deleting any files. Parts must be immutable for the lifetime of the engine.
func OpenReadOnly(ctx context.Context, path string) (_ *Engine, err error) {
	if path == "" {
		return nil, errors.New("native root required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path, err = filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	path, err = filepath.EvalSymlinks(path)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	lock, err := lockReadOnly(root)
	if err != nil {
		return nil, fmt.Errorf("lock native owner: %w", errors.Join(err, root.Close()))
	}
	e := &Engine{path: path, root: root, lock: lock, byScope: make(map[v2part.Scope]int), names: make(map[nameID]string)}
	if err := e.load(ctx, root); err != nil {
		return nil, errors.Join(err, e.Close())
	}
	return e, nil
}

// Snapshot acquires a reader of the exact opened catalog and files.
func (e *Engine) Snapshot() (*Snapshot, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closing {
		return nil, os.ErrClosed
	}
	e.readers.Add(1)
	return &Snapshot{owner: e}, nil
}

// Close prevents new snapshots and waits for existing readers before releasing
// the pinned files and owner lock. Concurrent callers receive the same result.
func (e *Engine) Close() error {
	e.closeOnce.Do(func() {
		e.mu.Lock()
		e.closing = true
		e.mu.Unlock()
		e.readers.Wait()
		for _, p := range e.parts {
			e.closeErr = errors.Join(e.closeErr, p.pin.Close())
		}
		e.closeErr = errors.Join(e.closeErr, e.root.Close(), e.lock.Close())
	})
	return e.closeErr
}

func (e *Engine) addNames(names []nameBinding) error {
	type scopedName struct {
		group v2part.Group
		name  string
	}
	seen := make(map[scopedName]struct{}, len(names))
	for _, n := range names {
		if n.Group == "" || n.Name == "" || len(n.Name) > v2part.MaxNameBytes || partsformat.Route(v2part.ID(n.Name)) != n.Shard {
			return errors.New("invalid native name binding")
		}
		key := scopedName{n.Group, n.Name}
		_, duplicateName := seen[key]
		if _, duplicateID := e.names[n.nameID]; duplicateID || duplicateName {
			return errors.New("duplicate native name binding")
		}
		seen[key] = struct{}{}
		e.names[n.nameID] = n.Name
	}
	return nil
}
