package carbon

import (
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/go-graphite/go-carbon/internal/handoff"
)

const testHandoffSuccessorDir = "GRAPHITE_TEST_HANDOFF_SUCCESSOR_DIR"

var startStorageTestsEarly bool
var startIsolatedTestsEarly bool
var testAppCPUs int

// Capability probes execute the already running test binary. This avoids shell
// startup/assessment consuming a handoff deadline on a busy host.
func TestMain(m *testing.M) {
	if protocol, ok := map[string]string{
		"-handoff-protocol":              handoff.Protocol,
		"-input-handoff-protocol":        handoff.InputProtocol,
		"-shared-store-handoff-protocol": handoff.SharedStoreProtocol,
		"-store-input-handoff-protocol":  handoff.StoreInputProtocol,
	}[firstTestArgument()]; ok {
		capability := map[string]string{
			"-handoff-protocol": "read", "-input-handoff-protocol": "input",
			"-shared-store-handoff-protocol": "shared", "-store-input-handoff-protocol": "store-input",
		}[os.Args[1]]
		if !strings.Contains(","+filepath.Base(os.Args[0])+",", ","+capability+",") {
			syscall.Exit(2)
		}
		fmt.Println(protocol)
		// This one-shot helper starts no test goroutines. Bypass the race runtime's
		// exit grace period: the real daemon's capability response has no such delay.
		syscall.Exit(0)
	}
	flag.Parse()
	explicitParallel := false
	flag.Visit(func(f *flag.Flag) {
		explicitParallel = explicitParallel || f.Name == "test.parallel"
	})
	startStorageTestsEarly = flag.Lookup("test.shuffle").Value.String() == "off"
	available := runtime.GOMAXPROCS(0)
	parallelSlots := cap(isolatedTestSlots)
	cpus := min(available, 4)
	if !testing.Short() && available >= 24 {
		// Overlap file and process waits while leaving CPU for the replay
		// and store goroutines each child runs.
		if memory, err := availableMemory(); err == nil && memory >= 32<<30 {
			isolatedTestSlots = make(chan struct{}, 12)
			crashTestSlots = make(chan struct{}, 8)
			cpus = min(available, 8)
			// Waiting for either storage limit still holds a testing slot.
			parallelSlots = 256
		}
	}
	if !explicitParallel {
		_ = flag.Set("test.parallel", strconv.Itoa(parallelSlots))
	} else if parallel, err := strconv.Atoi(flag.Lookup("test.parallel").Value.String()); err == nil && parallel > 0 {
		// Isolated subprocesses use a separate admission limit. A test slot
		// can be parked waiting for process startup, a socket or disk I/O.
		// Keep the process limit small in explicitly constrained runs, while
		// preserving the runner's limit for in-process Go tests.
		startStorageTestsEarly = startStorageTestsEarly && parallel > 1
		startIsolatedTestsEarly = startStorageTestsEarly
		// Budget four available CPUs per subprocess for its two Go CPUs,
		// race instrumentation and the concurrent in-process tests.
		processLimit := min(cap(isolatedTestSlots), max(parallel, available/4))
		if parallel == 1 {
			processLimit = 1
		}
		isolatedTestSlots = make(chan struct{}, processLimit)
		crashTestSlots = make(chan struct{}, min(cap(crashTestSlots), parallel))
	}

	// Integration fixtures write only a few MiB. Production's percentage-based
	// reserve can exceed all remaining space on a shared development machine,
	// intentionally blocking capture forever. Give fixtures stable headroom,
	// including crash subprocesses, while retaining real statfs errors. Disk
	// pressure tests supply explicit samples through updateDiskSpace.
	diskUsage := startupDiskUsage
	startupDiskUsage = func(path string) (uint64, uint64, error) {
		_, _, err := diskUsage(path)
		return 1 << 30, 2 << 30, err
	}

	if os.Getenv(isolatedTestCase) != "" {
		// Storage subprocesses share the host with other builds. Keep their
		// GC and worker schedulers from each claiming every available CPU.
		cpus = min(cpus, 2)
	}
	testAppCPUs = cpus
	runtime.GOMAXPROCS(cpus)
	_ = os.Setenv("GOMAXPROCS", strconv.Itoa(cpus))

	var probeDir string
	if os.Getenv(testHandoffSuccessorDir) == "" {
		var err error
		probeDir, err = os.MkdirTemp("", "carbon-test-probes-")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		binary, err := os.Executable()
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		for _, capabilities := range []string{"read,shared", "read,shared,input", "read,input", "read,input,store-input"} {
			path := filepath.Join(probeDir, capabilities)
			if err := os.Symlink(binary, path); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
		}
		// All capability paths execute the same binary. Warm it once before
		// the timed capability checks.
		if !testing.Short() {
			if err := exec.Command(filepath.Join(probeDir, "read,shared"), "-handoff-protocol").Run(); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
		}
		_ = os.Setenv(testHandoffSuccessorDir, probeDir)
	}

	var seedDir string
	if os.Getenv(incrementalSeedEnv) == "" {
		var err error
		seedDir, err = os.MkdirTemp("", "carbon-test-seed-")
		if err == nil {
			seed := filepath.Join(seedDir, "seed.wsp")
			err = buildIncrementalSeed(seed)
			if err == nil {
				err = os.Setenv(incrementalSeedEnv, seed)
			}
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			_ = os.RemoveAll(seedDir)
			os.Exit(1)
		}
	}
	// These short storage fixtures mostly wait for disk. Bound both the runner
	// and process fanout explicitly; m.Run still parses an explicit -parallel.
	_ = flag.Set("test.parallel", strconv.Itoa(cap(isolatedTestSlots)))
	code := m.Run()
	if probeDir != "" {
		_ = os.RemoveAll(probeDir)
	}
	if seedDir != "" {
		_ = os.RemoveAll(seedDir)
	}
	os.Exit(code)
}

func firstTestArgument() string {
	if len(os.Args) > 1 {
		return os.Args[1]
	}
	return ""
}
