package carbonserver

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/cockroachdb/pebble/vfs"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
)

// Keep catalog and query fixtures on the real Pebble paths without device I/O.
// Tests that exercise files or crash recovery open their own on-disk stores.
func openMemoryMetricStore(t *testing.T, options store.Options) *store.Store {
	t.Helper()
	options.CacheSize = 1 << 20
	options.MemTableSize = 1 << 20
	var fs vfs.FS = vfs.NewMem()
	if options.IncrementalSource != "" {
		fs = slowCommitFS{FS: fs, source: options.IncrementalSource}
	}
	// Mapped-index tests also resolve the store directory in the OS filesystem.
	db, err := store.Open(t.TempDir(), options.WithFS(fs))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

var fixtureDirectory string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "carbonserver-fixtures-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fixtureDirectory = dir
	code := m.Run()
	if err := os.RemoveAll(dir); err != nil {
		fmt.Fprintln(os.Stderr, err)
		code = 1
	}
	os.Exit(code)
}

var snapshotFixtureTemplate struct {
	sync.Once
	root    string
	cache   string
	entries []FLCEntry
}

// readOnlySnapshotFixture shares both the source tree and the saved generation.
func readOnlySnapshotFixture(t *testing.T) (string, string, []FLCEntry) {
	t.Helper()
	snapshotFixtureTemplate.Do(func() {
		root := filepath.Join(fixtureDirectory, "snapshot-root")
		cache := filepath.Join(fixtureDirectory, "snapshot-cache", "files.gzip")
		for _, dir := range []string{root, filepath.Dir(cache)} {
			if err := os.MkdirAll(dir, 0700); err != nil {
				t.Fatal(err)
			}
		}
		entries := buildSnapshotFixture(t, root, cache)
		snapshotFixtureTemplate.root = root
		snapshotFixtureTemplate.cache = cache
		snapshotFixtureTemplate.entries = entries
	})
	if snapshotFixtureTemplate.cache == "" {
		t.Fatal("snapshot fixture initialization failed")
	}
	return snapshotFixtureTemplate.cache, snapshotFixtureTemplate.root, append([]FLCEntry(nil), snapshotFixtureTemplate.entries...)
}

// snapshotFixture gives each writer a private generation beside the shared source tree.
func snapshotFixture(t *testing.T) (string, string, []FLCEntry) {
	t.Helper()
	source, root, entries := readOnlySnapshotFixture(t)
	cache := filepath.Join(t.TempDir(), filepath.Base(source))
	copySnapshotFixture(t, source, cache, root)
	return cache, root, entries
}

// mutableSnapshotFixture also copies the source tree for tests that edit metrics on disk.
func mutableSnapshotFixture(t *testing.T) (string, string, []FLCEntry) {
	t.Helper()
	source, _, entries := readOnlySnapshotFixture(t)
	root := t.TempDir()
	cache := filepath.Join(t.TempDir(), filepath.Base(source))
	for _, entry := range entries {
		path := filepath.Join(root, entry.Path)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	copySnapshotFixture(t, source, cache, root)
	return cache, root, entries
}

func copySnapshotFixture(t *testing.T, source, cache, root string) {
	t.Helper()
	files, err := os.ReadDir(filepath.Dir(source))
	if err != nil {
		t.Fatal(err)
	}
	manifestPath := snapshotManifestPath(source)
	for _, file := range files {
		if file.Name() == filepath.Base(manifestPath) {
			continue
		}
		info, err := file.Info()
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(filepath.Dir(source), file.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(filepath.Dir(cache), file.Name()), data, info.Mode().Perm()); err != nil {
			t.Fatal(err)
		}
	}
	manifest, err := readIndexSnapshotManifest(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	manifest.Root, manifest.Device, manifest.Inode, err = snapshotRootIdentity(root)
	if err != nil {
		t.Fatal(err)
	}
	manifest.Source, err = snapshotSourceIdentity(cache)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(snapshotManifestPath(cache), data, 0600); err != nil {
		t.Fatal(err)
	}
}
