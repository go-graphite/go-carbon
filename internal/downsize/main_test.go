package downsize

import (
	"bytes"
	"context"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
)

func TestMain(m *testing.M) {
	// Fixtures use made-up host names; they must not hit real DNS.
	lookupHost = func(_ context.Context, host string) ([]string, error) { return []string{host}, nil }
	syncStateFile = syncTestStateFile
	os.Exit(m.Run())
}

var unsyncedStateDirs sync.Map

// Use a real local filesystem for replay and rename tests that only need
// written data to survive a process exit. Plain t.TempDir keeps real syncs.
func unsyncedStateDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	registerUnsyncedStateDir(t, dir)
	return dir
}

func registerUnsyncedStateDir(t *testing.T, dir string) {
	t.Helper()
	dir = filepath.Clean(dir)
	unsyncedStateDirs.Store(dir, struct{}{})
	t.Cleanup(func() { unsyncedStateDirs.Delete(dir) })
}

func syncTestStateFile(f *os.File) error {
	for path := filepath.Clean(f.Name()); ; {
		if _, ok := unsyncedStateDirs.Load(path); ok {
			return nil
		}
		parent := filepath.Dir(path)
		if parent == path {
			return f.Sync()
		}
		path = parent
	}
}

// The child isolates process-wide state. Start it before parallel journal
// tests open file locks, then let its work overlap the rest of the package.
func runInTestProcess(t *testing.T, run func()) {
	t.Helper()
	const child = "DOWNSIZE_TEST_CHILD"
	if os.Getenv(child) == t.Name() {
		run()
		return
	}
	// Keep Go's subtest selection when the caller supplied a subtest filter.
	if strings.Contains(flag.Lookup("test.run").Value.String(), "/") ||
		strings.Contains(flag.Lookup("test.skip").Value.String(), "/") {
		run()
		return
	}
	args := []string{"-test.run=^" + regexp.QuoteMeta(t.Name()) + "$", "-test.parallel=" + flag.Lookup("test.parallel").Value.String()}
	if testing.CoverMode() != "" && os.Getenv("GOCOVERDIR") != "" {
		args = append(args, "-test.gocoverdir="+os.Getenv("GOCOVERDIR"))
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], args...)
	cmd.Env = append(os.Environ(), child+"="+t.Name())
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Parallel()
	if err := cmd.Wait(); err != nil {
		t.Fatalf("test process: %v\n%s", err, output.Bytes())
	}
}
