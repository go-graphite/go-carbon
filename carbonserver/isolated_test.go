package carbonserver

import (
	"flag"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"
)

// Tests that change global hooks or measure process-wide allocation and read
// counters own a process. Coverage stays in-process.
// Child tests report races during execution and can exit as soon as they join.
func testRaceExitEnv() string {
	return "GORACE=" + os.Getenv("GORACE") + " atexit_sleep_ms=0"
}

func isolatedCarbonserverTest(t *testing.T) bool {
	t.Helper()
	const key = "GO_CARBONSERVER_ISOLATED_TEST"
	if os.Getenv(key) == t.Name() || testing.CoverMode() != "" {
		return false
	}
	t.Parallel()
	path, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	pattern := "^" + regexp.QuoteMeta(t.Name()) + "$"
	if filter := flag.Lookup("test.run"); filter != nil {
		if parts := strings.SplitN(filter.Value.String(), "/", 2); len(parts) == 2 {
			pattern += "/" + parts[1]
		}
	}
	args := []string{"-test.run=" + pattern, "-test.v"}
	if deadline, ok := t.Deadline(); ok {
		args = append(args, "-test.timeout="+time.Until(deadline).String())
	}
	cmd := exec.CommandContext(t.Context(), path, args...)
	cmd.Env = append(os.Environ(), key+"="+t.Name(), testRaceExitEnv())
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("isolated test: %v\n%s", err, output)
	}
	if testing.Verbose() {
		t.Logf("%s", output)
	}
	return true
}
