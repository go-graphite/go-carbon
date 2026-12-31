package storecopy

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	syncfixture "github.com/go-graphite/go-carbon/internal/filesync/fixture"
)

var fixtureSyncs *syncfixture.Syncs

func TestSyncCopiedFilesReportsWorkerError(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	files := []File{{Name: "first"}, {Name: "second"}}
	for _, file := range files {
		if err := root.WriteFile(file.Name, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}

	barrierErr := errors.New("copied file sync failed")
	var mu sync.Mutex
	var calls []string
	fixtureSyncs.Register(t, dir, func(path string, file interface{ Sync() error }) error {
		name := filepath.Base(path)
		mu.Lock()
		calls = append(calls, name)
		mu.Unlock()
		if name == "first" {
			return barrierErr
		}
		return file.Sync()
	})
	if err := syncFiles(root, files); !errors.Is(err, barrierErr) {
		t.Fatalf("copied files sync = %v, want %v", err, barrierErr)
	}
	slices.Sort(calls)
	if want := []string{"first", "second"}; !slices.Equal(calls, want) {
		t.Fatalf("sync calls = %v, want %v", calls, want)
	}
}

func TestPreparedRecordSyncOrder(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	var calls []string
	fixtureSyncs.Register(t, dir, func(path string, file interface{ Sync() error }) error {
		path = filepath.Clean(path)
		calls = append(calls, path)
		_, err := root.Stat("record")
		if path == dir && err != nil {
			t.Errorf("published record at directory sync: %v", err)
		}
		if path == filepath.Join(dir, "record.next") && !errors.Is(err, os.ErrNotExist) {
			t.Errorf("published record at staged file sync: %v", err)
		}
		return file.Sync()
	})
	if err := writePreparedBytes(root, "record", []byte("fixture")); err != nil {
		t.Fatal(err)
	}
	if want := []string{filepath.Join(dir, "record.next"), dir}; !slices.Equal(calls, want) {
		t.Fatalf("sync calls = %v, want %v", calls, want)
	}
}
