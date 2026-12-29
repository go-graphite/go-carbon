package carbon

import (
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/v2read"
	"github.com/go-graphite/go-whisper"
)

const rebootMetric = "reboot.metric"

var rebootBits = [...]uint64{
	0x400a000000000000, 0x8000000000000000, // sealed prefix: 3.25, -0
	0x3ff0000000000001, 0xc018000000000000, 0x0000000000000001,
	0x3fb999999999999a, 0x402b000000000000, 0xbff0000000000001,
}

const rebootPrefix = 2

func rebootApp(t *testing.T, root, mode string) *App {
	t.Helper()
	app := v2TestApp(t, root)
	setV2Mode(app, mode)
	app.Config.V2.SealInterval = &Duration{time.Hour}
	app.Config.Whisper.Schemas[0].Retentions = app.Config.Whisper.Schemas[0].Retentions[:1]
	app.Config.Cache.WriteoutMinPoints = len(rebootBits) + 1
	app.Config.Cache.WriteoutMaxDelay = Duration{time.Hour}
	app.Config.InputLog.SyncInterval = Duration{time.Hour}
	app.Config.InputLog.SegmentSize = minInputLogSegment
	app.Config.InputLog.MaxAge = Duration{720 * time.Hour}
	return app
}

func TestV2Reboot(t *testing.T) {
	if root := os.Getenv("GO_CARBON_TEST_V2_REBOOT_ROOT"); root != "" {
		stamp, err := strconv.ParseInt(os.Getenv("GO_CARBON_TEST_V2_REBOOT_TIME"), 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		runV2RebootChild(t, root, os.Getenv("GO_CARBON_TEST_V2_REBOOT_MODE"), stamp)
		return
	}
	for _, mode := range []string{v2Only, v2ServingDual} {
		t.Run(mode, func(t *testing.T) {
			t.Run("unsupported-log-setting", func(t *testing.T) {
				app := rebootApp(t, t.TempDir(), mode)
				app.Config.InputLog.Enabled = !app.Config.InputLog.Enabled
				err := app.Start()
				app.Stop()
				if err == nil || !strings.Contains(err.Error(), "input-log") {
					t.Fatalf("input-log enabled=%v: wanted configuration rejection, got %v", app.Config.InputLog.Enabled, err)
				}
			})
			for _, tc := range []struct {
				name string
				sig  syscall.Signal
				wipe bool
			}{
				{"kill-intact", syscall.SIGKILL, false},
				{"kill-wiped", syscall.SIGKILL, true},
				{"term-wiped", syscall.SIGTERM, true},
			} {
				t.Run(tc.name, func(t *testing.T) { testV2Reboot(t, mode, tc.sig, tc.wipe) })
			}
		})
	}
}

func testV2Reboot(t *testing.T, mode string, sig syscall.Signal, wipe bool) {
	t.Helper()
	root := t.TempDir()
	// The production tmpfs location, scoped to this test store. Only this
	// volatile tree disappears in the reboot model.
	volatile := rebootVolatileL0(root)
	if _, err := os.Stat("/dev/shm"); err == nil {
		t.Cleanup(func() {
			if err := os.RemoveAll(filepath.Dir(volatile)); err != nil {
				t.Error(err)
			}
		})
	} else if wipe {
		t.Skip("reboot model requires /dev/shm")
	}
	stamp := time.Now().Truncate(time.Minute).Add(-10 * time.Minute).Unix()
	log, err := os.Create(filepath.Join(root, "child.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	cmd := testCommand(t, "-test.run=^TestV2Reboot$")
	cmd.Env = append(os.Environ(),
		"GO_CARBON_TEST_V2_REBOOT_ROOT="+root,
		"GO_CARBON_TEST_V2_REBOOT_MODE="+mode,
		"GO_CARBON_TEST_V2_REBOOT_TIME="+strconv.FormatInt(stamp, 10))
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(root, "ready")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			output, _ := os.ReadFile(log.Name())
			t.Fatalf("crash child never reached the ready boundary:\n%s", output)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := cmd.Process.Signal(sig); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); sig == syscall.SIGTERM {
		if err != nil {
			output, _ := os.ReadFile(log.Name())
			t.Fatalf("stop child exit: %v\n%s", err, output)
		}
	} else {
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != sig {
			t.Fatalf("crash child exit: %v", err)
		}
	}
	if wipe {
		if err := os.RemoveAll(volatile); err != nil {
			t.Fatal(err)
		}
	} else {
		// Model a crash after seal commit whose directory still contains
		// the covered run. Render deduplication alone could hide replaying it.
		for _, path := range rebootRunFiles(t, root, ".covered.tmp") {
			if err := os.Rename(path, strings.TrimSuffix(path, ".covered.tmp")); err != nil {
				t.Fatal(err)
			}
		}
	}

	app := rebootApp(t, root, mode)
	if err := app.Start(); err != nil {
		t.Fatal(err)
	}
	defer app.Stop()

	wantPending := int64(len(rebootBits) - rebootPrefix)
	if wipe {
		wantPending = 0
	}
	wantLost := 0
	if wipe && sig == syscall.SIGKILL {
		wantLost = len(rebootBits) - rebootPrefix
	}
	pending := app.v2.store.Core.Observe().BufferedPoints
	doubled := max(0, pending-wantPending)
	lost, wrong := rebootDiff(t, app, stamp)
	var classicReplayed int64
	if log := app.inputLog.Load(); log != nil {
		classicReplayed = log.Metrics().ReplayedPoints
	}
	t.Logf("published=%d v2_lost=%d v2_doubled=%d v2_wrong_bits=%d classic_replayed=%d",
		len(rebootBits), lost, doubled, wrong, classicReplayed)
	if lost != wantLost || wrong != 0 || pending != wantPending {
		t.Errorf("recovered pending=%d, want %d, lost=%d, want %d, wrong=%d", pending, wantPending, lost, wantLost, wrong)
	}
	if mode == v2ServingDual && sig == syscall.SIGKILL && classicReplayed != int64(len(rebootBits)) {
		t.Errorf("classic replayed %d rows, want %d", classicReplayed, len(rebootBits))
	}
	if mode == v2ServingDual {
		checkRebootClassic(t, app, stamp, classicReplayed)
	}
}

func checkRebootClassic(t *testing.T, app *App, stamp int64, replayed int64) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for app.Persister.CommittedPoints() < uint64(replayed) {
		if time.Now().After(deadline) {
			t.Fatalf("classic persisted %d recovered rows", app.Persister.CommittedPoints())
		}
		time.Sleep(10 * time.Millisecond)
	}
	path := filepath.Join(app.Config.Whisper.DataDir, "reboot", "metric.wsp")
	w, err := whisper.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	got, err := w.Fetch(int(stamp-60), int(stamp)+60*(len(rebootBits)-1))
	if err != nil || got == nil {
		t.Fatalf("classic fetch: %v", err)
	}
	if got.FromTime() != int(stamp) || got.Step() != 60 || len(got.Values()) != len(rebootBits) {
		t.Fatalf("classic from=%d step=%d points=%d", got.FromTime(), got.Step(), len(got.Values()))
	}
	for i, bits := range rebootBits {
		if value := math.Float64bits(got.Values()[i]); value != bits {
			t.Errorf("classic %d: bits %016x, want %016x", stamp+int64(i)*60, value, bits)
		}
	}
}

func runV2RebootChild(t *testing.T, root, mode string, stamp int64) {
	t.Helper()
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM)
	defer signal.Stop(stop)
	app := rebootApp(t, root, mode)
	if err := app.Start(); err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("tcp", app.v2.server.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	send := func(start, end int) {
		t.Helper()
		for i := start; i < end; i++ {
			if _, err := fmt.Fprintf(conn, "%s %g %d\n", rebootMetric, math.Float64frombits(rebootBits[i]), stamp+int64(i)*60); err != nil {
				t.Fatal(err)
			}
		}
	}
	wait := func(check func() bool) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for !check() {
			if time.Now().After(deadline) {
				t.Fatalf("publication did not complete: receiver %+v, core %+v", app.v2.server.Stats(), app.v2.store.Core.Observe())
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	send(0, rebootPrefix)
	wait(func() bool {
		lost, wrong := rebootDiff(t, app, stamp)
		return lost == len(rebootBits)-rebootPrefix && wrong == 0
	})
	for _, path := range rebootRunFiles(t, root, "") {
		run, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path+".covered.tmp", run, 0600); err != nil {
			t.Fatal(err)
		}
	}
	for i, p := range app.v2.store.Producers {
		if err := app.v2.server.OnOwner(i, p.Flush); err != nil {
			t.Fatal(err)
		}
	}
	send(rebootPrefix, len(rebootBits))
	wait(func() bool {
		lost, wrong := rebootDiff(t, app, stamp)
		return lost == 0 && wrong == 0 && app.v2.store.Core.Observe().BufferedPoints == int64(len(rebootBits)-rebootPrefix)
	})
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if log := app.inputLog.Load(); log != nil {
		if err := log.Sync(); err != nil {
			t.Fatal(err)
		}
		if got := log.Metrics().PointsWritten; got != int64(len(rebootBits)) {
			t.Fatalf("classic logged %d rows, want %d", got, len(rebootBits))
		}
	}
	if err := os.WriteFile(filepath.Join(root, "ready"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	// Match the daemon's graceful stop entry point. SIGKILL bypasses it.
	<-stop
	if err := app.DumpStop(); err != nil {
		t.Fatal(err)
	}
}

func rebootVolatileL0(root string) string {
	return filepath.Join("/dev/shm/go-carbon-v2-l0", root, "v2")
}

func rebootRunFiles(t *testing.T, root, suffix string) []string {
	t.Helper()
	var runs []string
	for _, dir := range []string{
		filepath.Join(root, "v2", "placement-group-*", "core", "owner-*", "l0"),
		filepath.Join(rebootVolatileL0(root), "owner-*"),
	} {
		matches, err := filepath.Glob(filepath.Join(dir, "l0-*"+suffix))
		if err != nil {
			t.Fatal(err)
		}
		runs = append(runs, matches...)
	}
	if len(runs) == 0 {
		t.Fatal("no published L0 runs")
	}
	return runs
}

func rebootDiff(t *testing.T, app *App, stamp int64) (lost, wrong int) {
	t.Helper()
	series, err := app.v2.reader.Fetch(t.Context(), rebootMetric, int(stamp-60), int(stamp)+60*(len(rebootBits)-1))
	if errors.Is(err, v2read.ErrNotFound) || (err == nil && series == nil) {
		return len(rebootBits), 0
	}
	if err != nil {
		t.Fatal(err)
	}
	if series.Step() != 60 {
		t.Fatalf("step %d, want 60", series.Step())
	}
	for i, bits := range rebootBits {
		offset := int(stamp) + 60*i - series.FromTime()
		if offset < 0 || offset%60 != 0 || offset/60 >= len(series.Occupied) || !series.Occupied[offset/60] {
			lost++
		} else if math.Float64bits(series.Values()[offset/60]) != bits {
			wrong++
		}
	}
	return lost, wrong
}
