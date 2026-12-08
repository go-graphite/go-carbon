package carbon

import (
	"flag"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

// Storage integration processes are memory intensive. Bound their fanout even
// when the test binary inherits a large GOMAXPROCS or -test.parallel setting.
var isolatedTestSlots = make(chan struct{}, 8)
var isolatedTestStorage sync.RWMutex
var isolatedFallbackSlots = make(chan struct{}, 3)

// Crash children can start a real store before exiting. Keep their I/O fanout
// bounded across matrices, separately from the other isolated cases.
var crashTestSlots = make(chan struct{}, 4)

func isolatedCrashTestProcess(t *testing.T) bool {
	t.Helper()
	return isolatedTestProcessMode(t, true, crashTestSlots)
}

func limitCrashTest(t *testing.T) {
	t.Helper()
	crashTestSlots <- struct{}{}
	t.Cleanup(func() { <-crashTestSlots })
}

const isolatedTestCase = "GRAPHITE_TEST_ISOLATED_CASE"

func requireFullCarbonTest(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("requires the full carbon integration suite")
	}
}

// These integration cases capture process-global logs and hooks. Isolate each
// case so they can run together, using the same binary and race instrumentation.
// Coverage and selective subtest runs stay in process, retaining their profiles
// and Go's complete subtest filter semantics.
func isolatedTestProcess(t *testing.T) bool {
	return isolatedTestProcessMode(t, true, nil)
}

// Spare the paced fallback senders from competing with too many other paced
// senders. The other handoff matrices use the ordinary storage process limit.
func isolatedFallbackTestProcess(t *testing.T) bool {
	return isolatedTestProcessMode(t, true, isolatedFallbackSlots)
}

// A matrix may overlap when its cases isolate their process-global state.
// Selective subtest and coverage runs retain serial access to process globals.
func parallelTestMatrix(t *testing.T) {
	t.Helper()
	requireFullCarbonTest(t)
	if os.Getenv(isolatedTestCase) == "" && testing.CoverMode() == "" &&
		!strings.Contains(flag.Lookup("test.run").Value.String(), "/") {
		t.Parallel()
	}
}

// Wall-clock handoff tests model a bounded sender buffer. Run those processes
// exclusively so competing storage startups do not consume the simulated outage
// budget before the handoff itself can run.
func isolatedTestProcessSerial(t *testing.T) bool {
	return isolatedTestProcessMode(t, false, nil)
}

func isolatedTestProcessMode(t *testing.T, parallel bool, slots chan struct{}) bool {
	t.Helper()
	requireFullCarbonTest(t)
	name := os.Getenv(isolatedTestCase)
	if name == t.Name() || strings.HasPrefix(name, t.Name()+"/") || (name != "" && strings.HasPrefix(t.Name(), name+"/")) || testing.CoverMode() != "" ||
		strings.Contains(flag.Lookup("test.run").Value.String(), "/") {
		return false
	}
	if parallel {
		t.Parallel()
	}
	if slots != nil {
		slots <- struct{}{}
		defer func() { <-slots }()
	}
	// Acquire only after Parallel releases the parent runner.
	if parallel {
		isolatedTestStorage.RLock()
		defer isolatedTestStorage.RUnlock()
	} else {
		isolatedTestStorage.Lock()
		defer isolatedTestStorage.Unlock()
	}
	isolatedTestSlots <- struct{}{}
	defer func() { <-isolatedTestSlots }()
	parts := strings.Split(t.Name(), "/")
	for i := range parts {
		parts[i] = "^" + regexp.QuoteMeta(parts[i]) + "$"
	}
	args := []string{"-test.run=" + strings.Join(parts, "/"), "-test.v"}
	if deadline, ok := t.Deadline(); ok {
		args = append(args, "-test.timeout="+time.Until(deadline).String())
	}
	for _, name := range []string{"test.parallel", "test.short", "test.skip"} {
		args = append(args, "-"+name+"="+flag.Lookup(name).Value.String())
	}
	// The package deadline bounds the process. Individual asynchronous waits
	// observe their own progress; output volume is not a reliable heartbeat.
	cmd := exec.CommandContext(t.Context(), os.Args[0], args...)
	cmd.Env = append(os.Environ(), isolatedTestCase+"="+t.Name())
	// Stream phase and failure output while the child is alive. Buffering it
	// until Wait returns loses the child's diagnostics if the package expires.
	cmd.Stdout = t.Output()
	cmd.Stderr = cmd.Stdout
	if err := cmd.Run(); err != nil {
		t.Fatalf("isolated case: %v", err)
	}
	return true
}
