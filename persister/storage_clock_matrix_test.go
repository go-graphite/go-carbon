package persister

import (
	"flag"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

var storageClockProcesses = sync.OnceValue(func() chan struct{} {
	parallel, _ := strconv.Atoi(flag.Lookup("test.parallel").Value.String())
	return make(chan struct{}, max(1, min(4, parallel)))
})

// Each clock-controlled test runs its whole matrix in one child so it can
// install whisper.Now for all cases and amortize subprocess startup. The
// same pool bounds filesystem pressure from abrupt-exit writers. Coverage
// and subtest filters use the in-process path.
func isolatedStorageTest(t *testing.T) bool {
	t.Helper()
	const child = "GO_CARBON_STORAGE_TEST"
	if os.Getenv(child) == t.Name() || testing.CoverMode() != "" || strings.Contains(flag.Lookup("test.run").Value.String(), "/") {
		return false
	}
	t.Parallel()
	processes := storageClockProcesses()
	processes <- struct{}{}
	defer func() { <-processes }()
	args := []string{"-test.run=^" + regexp.QuoteMeta(t.Name()) + "$", "-test.count=1"}
	verbose := flag.Lookup("test.v").Value.String() == "true"
	if verbose {
		args = append(args, "-test.v")
	}
	if deadline, ok := t.Deadline(); ok {
		args = append(args, "-test.timeout="+time.Until(deadline).String())
	}
	for _, name := range []string{"test.parallel", "test.short", "test.skip"} {
		args = append(args, "-"+name+"="+flag.Lookup(name).Value.String())
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], args...)
	cmd.Env = append(os.Environ(), child+"="+t.Name())
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("isolated storage test: %v\n%s", err, output)
	}
	if verbose {
		t.Logf("%s", output)
	}
	return true
}
