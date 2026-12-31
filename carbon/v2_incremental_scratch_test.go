package carbon

import (
	"crypto/sha256"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestIncrementalIndexScratchLocation(t *testing.T) {
	root := t.TempDir()
	seedWalkStore(t, root, 1)

	t.Run("read-only union", func(t *testing.T) {
		app := walkApp(t, root, t.TempDir(), "v2")
		history := sharedStorePath(app.Config)
		before := historyInventory(t, history)
		if err := app.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(app.Stop)
		waitMigration(t, func() bool { return app.Carbonserver.CurrentFileIndex() != nil })
		if app.MetricStore == nil || !app.MetricStore.ReadOnly() || !app.Carbonserver.HasMappedIndex() {
			t.Fatal("expected a mapped index over read-only classic history")
		}
		app.Stop()
		if after := historyInventory(t, history); !slices.Equal(before, after) {
			t.Fatalf("read-only history inventory changed:\nbefore: %v\nafter:  %v", before, after)
		}
		checkIncrementalScratchDirectory(t, app.Config.V2.Path)
	})

	t.Run("classic", func(t *testing.T) {
		app := walkApp(t, root, t.TempDir(), "v1")
		if err := app.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(app.Stop)
		waitMigration(t, func() bool { return app.Carbonserver.CurrentFileIndex() != nil })
		checkIncrementalScratchDirectory(t, sharedStorePath(app.Config))
		if _, err := os.Stat(filepath.Join(app.Config.V2.Path, ".incremental-index")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unexpected classic scratch under v2.path: %v", err)
		}
	})
}

func checkIncrementalScratchDirectory(t *testing.T, root string) {
	t.Helper()
	path := filepath.Join(root, ".incremental-index")
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", path)
	}
}

type historyEntry struct {
	name   string
	size   int64
	mtime  int64
	sha256 [sha256.Size]byte
}

func historyInventory(t *testing.T, root string) []historyEntry {
	t.Helper()
	var inventory []historyEntry
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		record := historyEntry{name: name}
		// Record directories too so an empty scratch directory fails the comparison.
		if !entry.IsDir() {
			info, err := entry.Info()
			if err != nil {
				return err
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			record.size = info.Size()
			record.mtime = info.ModTime().UnixNano()
			record.sha256 = sha256.Sum256(data)
		}
		inventory = append(inventory, record)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return inventory
}
