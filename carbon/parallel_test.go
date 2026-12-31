package carbon

import (
	"context"
	"flag"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

type testProcessSchedule int

const (
	serialTestProcess testProcessSchedule = iota
	parallelTestProcess
	lifecycleTestProcess
	exclusiveLifecycleTestProcess
)

// Storage integration processes are memory intensive. Bound their fanout even
// when the test binary inherits a large GOMAXPROCS or -test.parallel setting.
var isolatedTestSlots = make(chan struct{}, 6)
var isolatedTestStorage sync.RWMutex
var isolatedFallbackSlots = make(chan struct{}, 3)

// Crash children can start a real store before exiting. Keep their I/O fanout
// bounded across matrices, separately from the other isolated cases.
var crashTestSlots = make(chan struct{}, 4)

func isolatedCrashTestProcess(t *testing.T) bool {
	t.Helper()
	return isolatedTestProcessMode(t, lifecycleTestProcess, crashTestSlots)
}

func limitCrashTest(t *testing.T) {
	t.Helper()
	crashTestSlots <- struct{}{}
	t.Cleanup(func() { <-crashTestSlots })
}

const isolatedTestCase = "GRAPHITE_TEST_ISOLATED_CASE"

func requireFullCarbonTest(t *testing.T, coverage ...string) {
	t.Helper()
	if testing.Short() {
		if len(coverage) == 0 {
			t.Skip("requires the full carbon integration suite")
		}
		t.Skip("full carbon suite covers " + strings.Join(coverage, ", "))
	}
}

// These integration cases capture process-global logs and hooks. Isolate each
// case so they can run together, using the same binary and race instrumentation.
// Coverage and selective subtest runs stay in process, retaining their profiles
// and Go's complete subtest filter semantics.
func isolatedTestProcess(t *testing.T) bool {
	t.Helper()
	return isolatedTestProcessMode(t, parallelTestProcess, nil)
}

// Spare the paced fallback senders from competing with too many other paced
// senders. The other handoff matrices use the ordinary storage process limit.
func isolatedFallbackTestProcess(t *testing.T) bool {
	t.Helper()
	return isolatedTestProcessMode(t, lifecycleTestProcess, isolatedFallbackSlots)
}

// A matrix may overlap when its cases isolate their process-global state.
// Selective subtest and coverage runs retain serial access to process globals.
func parallelTestMatrix(t *testing.T) {
	t.Helper()
	requireFullCarbonTest(t)
	if parallelTestMatrixEnabled() {
		t.Parallel()
	}
}

func parallelTestMatrixEnabled() bool {
	return os.Getenv(isolatedTestCase) == "" && !inProcessCarbonTest()
}

func inProcessCarbonTest() bool {
	return testing.CoverMode() != "" || strings.Contains(flag.Lookup("test.run").Value.String(), "/")
}

// Each case owns a subprocess. Let it submit while the parent registers the
// matrix, or pause the parent first when Go controls admission.
func runLifecycleMatrix(t *testing.T, coverage string, run func(*testing.T)) {
	t.Helper()
	requireFullCarbonTest(t, coverage)
	if !parallelTestMatrixEnabled() {
		run(t)
		return
	}
	if !startStorageTestsEarly {
		t.Parallel()
	}
	run(t)
	if startStorageTestsEarly {
		t.Parallel()
	}
}

func isolatedLifecycleCase(t *testing.T) bool {
	t.Helper()
	return isolatedTestProcessMode(t, lifecycleTestProcess, nil)
}

func isolatedExclusiveLifecycleCase(t *testing.T) bool {
	t.Helper()
	return isolatedTestProcessMode(t, exclusiveLifecycleTestProcess, nil)
}

// Wall-clock handoff tests model a bounded sender buffer. Run those processes
// exclusively so competing storage startups do not consume the simulated outage
// budget before the handoff itself can run.
func isolatedTestProcessSerial(t *testing.T) bool {
	t.Helper()
	return isolatedTestProcessMode(t, serialTestProcess, nil)
}

func isolatedTestProcessMode(t *testing.T, schedule testProcessSchedule, slots chan struct{}) bool {
	t.Helper()
	requireFullCarbonTest(t)
	name := os.Getenv(isolatedTestCase)
	if inProcessCarbonTest() || name == t.Name() || strings.HasPrefix(name, t.Name()+"/") ||
		(name != "" && strings.HasPrefix(t.Name(), name+"/")) {
		return false
	}
	parts := strings.Split(t.Name(), "/")
	for i := range parts {
		parts[i] = "^" + regexp.QuoteMeta(parts[i]) + "$"
	}
	args := []string{"-test.run=" + strings.Join(parts, "/"), "-test.v"}
	for _, name := range []string{"test.parallel", "test.short", "test.skip"} {
		args = append(args, "-"+name+"="+flag.Lookup(name).Value.String())
	}
	parallel := schedule == parallelTestProcess || schedule == lifecycleTestProcess
	lifecycle := schedule == lifecycleTestProcess || schedule == exclusiveLifecycleTestProcess
	early := startStorageTestsEarly && (lifecycle || startIsolatedTestsEarly && parallel)
	run := func() error { return runCarbonTestProcess(t, args, parallel, slots) }
	var err error
	if early {
		// Admission must not block subtest registration at the parallel barrier.
		done := make(chan error, 1)
		go func() { done <- run() }()
		t.Parallel()
		err = <-done
	} else {
		// Exclusive cases can use the matrix parent's slot. Pausing each
		// one would spend several test slots waiting for the same lock.
		if parallel {
			t.Parallel()
		}
		err = run()
	}
	if err != nil {
		t.Fatalf("isolated case: %v", err)
	}
	return true
}

// Child tests report races during execution and can exit as soon as they join.
func testRaceExitEnv() string {
	return "GORACE=" + os.Getenv("GORACE") + " atexit_sleep_ms=0"
}

func runCarbonTestProcess(t *testing.T, args []string, parallel bool, slots chan struct{}) error {
	if slots != nil {
		slots <- struct{}{}
		defer func() { <-slots }()
	}
	if parallel {
		isolatedTestStorage.RLock()
		defer isolatedTestStorage.RUnlock()
	} else {
		isolatedTestStorage.Lock()
		defer isolatedTestStorage.Unlock()
	}
	isolatedTestSlots <- struct{}{}
	defer func() { <-isolatedTestSlots }()

	// Give the child the remaining package deadline after admission.
	if deadline, ok := t.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return context.DeadlineExceeded
		}
		args = append(args, "-test.timeout="+remaining.String())
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], args...)
	cmd.Env = append(os.Environ(), isolatedTestCase+"="+t.Name(),
		testRaceExitEnv())
	// Stream phase and failure output while the child is alive. Buffering it
	// until Wait returns loses the child's diagnostics if the package expires.
	cmd.Stdout = t.Output()
	cmd.Stderr = cmd.Stdout
	return cmd.Run()
}

// testCommand gives nested crash children the same cancellation and deadlock
// bound as their test. A separate wall-clock timer can expire during useful
// disk work, and the default child timeout could outlive its parent.
func testCommand(t *testing.T, args ...string) *exec.Cmd {
	t.Helper()
	if deadline, ok := t.Deadline(); ok {
		args = append(args, "-test.timeout="+time.Until(deadline).String())
	}
	return exec.CommandContext(t.Context(), os.Args[0], args...)
}
