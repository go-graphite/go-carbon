package recovery

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	syncfixture "github.com/go-graphite/go-carbon/internal/filesync/fixture"
)

var fixtureSyncs *syncfixture.Syncs

func TestMain(m *testing.M) {
	fixtureSyncs = syncfixture.Install()
	os.Exit(m.Run())
}

func TestPublishRecordSyncOrder(t *testing.T) {
	t.Parallel()
	for _, failSync := range []bool{false, true} {
		name := "success"
		if failSync {
			name = "file sync failure"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			final := filepath.Join(dir, manifestName)
			barrierErr := errors.New("file sync failed")
			var calls []string
			fixtureSyncs.Register(t, dir, func(path string, file interface{ Sync() error }) error {
				_, err := os.Stat(final)
				if path == dir {
					calls = append(calls, "directory")
					if err != nil {
						t.Errorf("published record at directory sync: %v", err)
					}
				} else {
					calls = append(calls, "file")
					if !strings.HasPrefix(filepath.Base(path), ".pending-manifest-") || !errors.Is(err, os.ErrNotExist) {
						t.Errorf("file sync of %q, published record stat = %v", path, err)
					}
					if failSync {
						return barrierErr
					}
				}
				return file.Sync()
			})

			err := publishRecord(dir, manifestName, "fixture")
			want := []string{"file", "directory"}
			if failSync {
				want = want[:1]
				if !errors.Is(err, barrierErr) {
					t.Fatalf("publish = %v, want %v", err, barrierErr)
				}
				entries, err := os.ReadDir(dir)
				if err != nil || len(entries) != 0 {
					t.Fatalf("failed publish left entries %v, %v", entries, err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(calls, want) {
				t.Fatalf("sync calls = %v, want %v", calls, want)
			}
		})
	}
}
