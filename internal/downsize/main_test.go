package downsize

import (
	"bytes"
	"context"
	"flag"
	"os"
	"os/exec"
	"regexp"
	"testing"
)

func TestMain(m *testing.M) {
	// Fixtures use made-up host names; they must not hit real DNS.
	lookupHost = func(_ context.Context, host string) ([]string, error) { return []string{host}, nil }
	os.Exit(m.Run())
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
