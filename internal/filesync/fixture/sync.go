// Package fixture configures file syncs in storage tests.
package fixture

import (
	"path/filepath"
	"sync"
	"testing"

	"github.com/go-graphite/go-carbon/internal/filesync"
)

// Syncs holds per-root hooks for one test binary.
type Syncs struct {
	roots sync.Map
}

// Install sets the test binary's hook. Call it once in TestMain before any
// stores are opened. Unregistered paths use the original sync operation.
func Install() *Syncs {
	s := &Syncs{}
	durable := filesync.Sync
	filesync.Sync = func(path string, file interface{ Sync() error }) error {
		for dir := filepath.Clean(path); ; {
			if hook, ok := s.roots.Load(dir); ok {
				return hook.(func(string, interface{ Sync() error }) error)(path, file)
			}
			parent := filepath.Dir(dir)
			if parent == dir || parent == "." {
				return durable(path, file)
			}
			dir = parent
		}
	}
	return s
}

// Register installs a hook for one private fixture before it opens any stores.
// A hook may be called concurrently. It returns the file's Sync error if it
// delegates to real I/O. Stop fixture workers before the test finishes.
func (s *Syncs) Register(t testing.TB, root string, hook func(string, interface{ Sync() error }) error) {
	t.Helper()
	root = filepath.Clean(root)
	if !filepath.IsAbs(root) || root == string(filepath.Separator) {
		t.Fatalf("file sync fixture needs a private absolute root: %q", root)
	}
	if _, ok := s.roots.LoadOrStore(root, hook); ok {
		t.Fatalf("file sync fixture already registered: %q", root)
	}
	t.Cleanup(func() { s.roots.Delete(root) })
}

// Skip skips device flushes for a logical fixture that only checks visibility
// within the running system. Fixtures that test crash recovery use real syncs.
func (s *Syncs) Skip(t testing.TB, root string) {
	t.Helper()
	s.Register(t, root, func(string, interface{ Sync() error }) error { return nil })
}
