package inputlog

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	syncfixture "github.com/go-graphite/go-carbon/internal/filesync/fixture"
)

var fixtureSyncs *syncfixture.Syncs

func TestMain(m *testing.M) {
	fixtureSyncs = syncfixture.Install()
	os.Exit(m.Run())
}

func TestCompactArrivalRequiresSyncedDowngradeGuard(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	barrierErr := errors.New("directory sync failed")
	fixtureSyncs.Register(t, dir, func(path string, file interface{ Sync() error }) error {
		if path != dir {
			return file.Sync()
		}
		target, err := os.Readlink(filepath.Join(dir, downgradeGuard))
		if err != nil || target != "." {
			t.Errorf("guard at directory sync = %q, %v", target, err)
		}
		return barrierErr
	})

	src := newFakeSource()
	log := openStarted(t, dir, Options{CompactArrival: true}, src)
	t.Cleanup(log.Kill)
	src.add("fixture.metric", 1, 1)
	if err := log.Sync(); !errors.Is(err, barrierErr) {
		t.Fatalf("journal sync = %v, want %v", err, barrierErr)
	}
	if got := files(t, dir, logSuffix); got != 0 {
		t.Fatalf("published %d segments before the downgrade guard was synced", got)
	}
}
