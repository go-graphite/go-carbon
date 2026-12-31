package fixture

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-graphite/go-carbon/internal/filesync"
)

var syncs *Syncs

func TestMain(m *testing.M) {
	syncs = Install()
	os.Exit(m.Run())
}

func TestOnlyRegisteredFixtureSkipsSync(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	logical := filepath.Join(root, "logical")
	syncs.Skip(t, logical)
	for _, tc := range []struct {
		dir  string
		want error
	}{
		{filepath.Join(logical, "nested"), nil},
		{logical + "-sibling", os.ErrClosed},
	} {
		if err := os.MkdirAll(tc.dir, 0700); err != nil {
			t.Fatal(err)
		}
		file, err := os.Create(filepath.Join(tc.dir, "closed"))
		if err != nil {
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		if err := filesync.File(file); !errors.Is(err, tc.want) {
			t.Errorf("sync in %s = %v, want %v", tc.dir, err, tc.want)
		}
	}
}
