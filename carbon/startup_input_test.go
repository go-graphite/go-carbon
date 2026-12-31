//go:build unix

package carbon

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/cache"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/handoff"
	"github.com/go-graphite/go-carbon/internal/recovery"
	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-carbon/receiver/tcp"
	"github.com/lomik/zapwriter"
	"github.com/zeebo/xxh3"
)

// Delay all storage/index work after the real input-only offer. More than the
// configured RAM read-ahead budget must still drain durably on each connection.
func TestStartupInputDrainsBeforeCheckpoint(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}
	defer zapwriter.Test()()
	path, cfg := newIncrementalAppConfig(t, defaultSharedTestSchema)
	seedIncrementalOriginals(t, cfg, "first")
	incrementalLease(t, cfg, 1, 0)
	short, err := os.MkdirTemp(os.TempDir(), "h-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(short)
	cfg.Dump.Enabled, cfg.Dump.Path, cfg.Dump.Format, cfg.Dump.StoreInputHandoff = true, short, "compact", true
	cfg.Tcp.Enabled, cfg.Tcp.Listen = true, "127.0.0.1:0"
	cfg.Common.MaxCPU = 4
	const readBlock = 64 << 10
	cfg.Tcp.HandoffReadAheadBytes = readBlock
	writeSharedConfig(t, path, cfg)
	old := startIncrementalApp(t, path)
	awaitHandoffSnapshot(t, old)
	address := old.Receivers[0].Receiver.(*tcp.TCP).Addr().String()
	next := New(path)
	if err := next.ParseConfig(); err != nil {
		t.Fatal(err)
	}
	nextCfg := *next.Config
	// This test measures capture, leaving room for unpublished shards.
	nextCfg.Cache.MaxSize = handoffRecoveryCacheSize
	nextCfg.Whisper.StoreSyncInterval = &Duration{10 * time.Millisecond}
	nextTCP := *next.Config.Tcp
	nextTCP.Listen = address
	nextCfg.Tcp = &nextTCP
	next.Config = &nextCfg
	defer next.Stop()
	captured := make(chan *startupInput, 1)
	start := make(chan struct{})
	release := sync.OnceFunc(func() { close(start) })
	defer release()
	started := make(chan error, 1)
	old.SetReadHandoff(storeHandoffSuccessor(t, true), func() {
		go func() {
			next.RegisterReadHandoff()
			next.beginRestart()
			if err := next.startStartupInput(); err != nil {
				started <- err
				return
			}
			captured <- next.startupInput
			<-start
			started <- next.Start()
		}()
	})
	saved := handoff.PeerExecutable
	handoff.PeerExecutable = func(*net.UnixConn) (string, error) { return storeHandoffSuccessor(t, true), nil }
	defer func() { handoff.PeerExecutable = saved }()
	stopped := make(chan error, 1)
	go func() { stopped <- old.DumpStop() }()
	var spool *startupInput
	select {
	case spool = <-captured:
	case err := <-started:
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		t.Fatal("early capture did not start", zapwriter.TestString())
	}
	if spool == nil || next.Cache != nil || next.MetricStore != nil {
		t.Fatal("capture waited for storage")
	}
	const clients, records = 2, 1024
	metricPath := strings.Repeat("longsegment.", 12)
	stamp := time.Now().Unix() - 5
	// Drive the actual plaintext receiver in process. The socket transfer is
	// exercised above; kernel loopback throughput must not decide whether the
	// capture sink drains before storage opens. Each reader still supplies more
	// than the configured allowance plus the extra in-flight block.
	var writers sync.WaitGroup
	for client := range clients {
		writers.Go(func() {
			name := fmt.Sprintf("client%d.%svalue", client, metricPath)
			reader := &startupPointReader{name: name, stamp: stamp, records: records}
			next.startupInput.receiver.HandleConnection(&startupReaderConn{Reader: reader})
			if reader.bytes <= cfg.Tcp.HandoffReadAheadBytes+readBlock {
				t.Error("fixture must exceed per-connection RAM budget", reader.bytes)
			}
		})
	}
	writers.Wait() // HandleConnection joins its final capture flush before return.
	if got := spool.points.Load(); got != clients*records {
		t.Fatal("input did not drain before checkpoint", got)
	}
	counts := map[string]int{}
	if err := visitCapture(spool, func(p *points.Points) {
		for _, d := range p.Data {
			if int(d.Value) != counts[p.Metric] {
				t.Error("capture lost, duplicated, or reordered points")
			}
			counts[p.Metric]++
		}
	}); err != nil {
		t.Fatal(err)
	}

	for name, count := range counts {
		if count != records {
			t.Fatalf("%s: captured %d, want %d", name, count, records)
		}
	}
	if len(counts) != clients {
		t.Fatal(counts)
	}
	// This case restarts the continuous queue, even when replay finishes
	// quickly. Keep the automatic direct switch from changing that path.
	spool.stopDirectSwitch()
	release()
	if err := awaitTestResult(t, "startup", started, testLogProgress); err != nil {
		t.Fatal(err, zapwriter.TestString())
	}
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	// Restart the continuous queue again after the initial checkpoint may have
	// retired. The third process must inherit input while older epoch files
	// replay, preserving a correction captured before storage opens.
	third := New(path)
	third.Config = &nextCfg
	defer third.Stop()
	thirdCaptured := make(chan *startupInput, 1)
	thirdStart := make(chan struct{})
	thirdRelease := sync.OnceFunc(func() { close(thirdStart) })
	defer thirdRelease()
	thirdReady := make(chan error, 1)
	thirdReleased := make(chan struct{})
	next.SetReadHandoff(storeHandoffSuccessor(t, true), func() {
		close(thirdReleased)
		go func() {
			third.RegisterReadHandoff()
			third.beginRestart()
			if err := third.startStartupInput(); err != nil {
				thirdReady <- err
				return
			}
			thirdCaptured <- third.startupInput
			<-thirdStart
			thirdReady <- third.Start()
		}()
	})
	stoppedAgain := make(chan error, 1)
	stopFailed := make(chan error, 1)
	go func() {
		err := next.DumpStop()
		if err == nil {
			select {
			case <-thirdReleased:
			default:
				err = fmt.Errorf("second stop did not request input handoff")
			}
		}
		if err != nil {
			stopFailed <- err
		}
		stoppedAgain <- err
	}()
	var thirdSpool *startupInput
	select {
	case thirdSpool = <-thirdCaptured:
	case err := <-stopFailed:
		t.Fatal("second stop failed", err, zapwriter.TestString())
	case err := <-thirdReady:
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		t.Fatal("streaming successor did not start capture", zapwriter.TestString())
	}
	if thirdSpool == nil {
		t.Fatal("streaming restart fell back to closed input")
	}
	name := "client0." + metricPath + "value"
	thirdSpool.receiver.HandleConnection(&startupReaderConn{Reader: strings.NewReader(fmt.Sprintf("%s 100001 %d\n", name, stamp))})
	if thirdSpool.points.Load() != 1 {
		t.Fatal("correction did not drain before checkpoint")
	}
	thirdRelease()
	if err := awaitTestResult(t, "second streaming restart", thirdReady, testLogProgress); err != nil {
		t.Fatal(err, zapwriter.TestString())
	}
	if err := <-stoppedAgain; err != nil {
		t.Fatal(err, zapwriter.TestString())
	}
	awaitTestProgress(t, "third replay", func() bool {
		return thirdSpool.replayedPoints.Load() == 1 && third.Cache.IsEmpty()
	}, func() any { return [2]int64{thirdSpool.replayedPoints.Load(), third.Cache.Size()} })
	snap, err := third.MetricStore.Snapshot(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, archive := range snap.Archives {
		for _, p := range archive.Points {
			if p.Timestamp == stamp {
				found = true
				if p.Value != 100001 {
					t.Fatal("second restart reverted a correction", p)
				}
			}
		}
	}
	if !found {
		t.Fatal("second restart lost the captured correction")
	}

}

func startupPoints(stamp int64, phase int) []*points.Points {
	switch phase {
	case 0:
		return []*points.Points{points.OnePoint("handoff.metric", 1, stamp-3).Add(2, stamp-2)}
	case 1:
		return []*points.Points{points.OnePoint("handoff.metric", 3, stamp-2).Add(4, stamp-1), points.OnePoint("tail.only", 11, stamp-1)}
	default:
		return []*points.Points{points.OnePoint("handoff.metric", 5, stamp-2).Add(6, stamp-1).Add(7, stamp), points.OnePoint("tail.only", 12, stamp)}
	}
}

// Crash-only recovery uses names already in this incremental fixture's file
// index. Its Buckyd/catalog refresher is disabled; discovering brand-new catalog
// names is separate from journal durability. The successor oracle covers those.
func predecessorPoints(stamp int64, phase int) []*points.Points {
	ps := startupPoints(stamp, phase)
	for _, p := range ps {
		if p.Metric == "handoff.metric" {
			p.Metric = "first"
		} else {
			p.Metric = "second"
		}
	}
	return ps
}

// The child exits without running any teardown: this is a process crash, not a
// simulated clean Close. The parent then uses the real App.Start recovery.
func TestStartupInputCrashProcess(t *testing.T) {
	stage := os.Getenv("HANDOFF_CRASH_STAGE")
	if stage == "" {
		return
	}
	stamp, _ := strconv.ParseInt(os.Getenv("HANDOFF_CRASH_STAMP"), 10, 64)
	if strings.HasPrefix(stage, "direct_") {
		startupDirectCrashChild(t, stage, stamp)
		return
	}
	// The crash writes a few frames. Keep both partitions and use the same
	// bounded buffers as the smaller resume fixture.
	s, err := openStartupInputWithPolicy(os.Getenv("HANDOFF_CRASH_TAIL"), chooseStartupPolicy(2, 8<<20, 1<<30))
	if err != nil {
		t.Fatal(err)
	}
	if stage == "before_append" {
		os.Exit(99)
	}
	for i, p := range startupPoints(stamp, 1) {
		shard := s.shards[xxh3.HashString(p.Metric)%uint64(len(s.shards))]
		raw := p.AppendBinary(nil)
		if stage == "during_append" && i == 1 {
			// Write the journal frame, then emulate a crash before its final
			// byte reached disk. No deferred seal or cursor publication runs.
			if err := shard.Write(raw, len(p.Data)); err != nil {
				t.Fatal(err)
			}
			if err := shard.file.Truncate(shard.current.Load().size.Load() - 1); err != nil {
				t.Fatal(err)
			}
			if err := shard.sync(); err != nil {
				t.Fatal(err)
			}
			os.Exit(99)
		}
		if err := shard.Write(raw, len(p.Data)); err != nil {
			t.Fatal(err)
		}
	}
	if stage == "after_write" {
		os.Exit(99)
	}
	for _, shard := range s.shards {
		if err := shard.sync(); err != nil {
			t.Fatal(err)
		}
	}
	if stage == "after_sync" {
		os.Exit(99)
	}
	if stage == "during_replay" {
		core := cache.New()
		if err := visitCapture(s, core.AddRecovered); err != nil {
			t.Fatal(err)
		}
		os.Exit(99)
	}
	if err := s.close(); err != nil {
		t.Fatal(err)
	}
	if stage == "after_seal" {
		os.Exit(99)
	}
	if stage == "during_pending_retirement" {
		// The checkpoint has been validated and its tails loaded when the
		// receiver sinks are wired. Its background retirement cannot start
		// until the receivers are ready. Interrupt the actual unlink sequence
		// at the index, after removing the cache/WAL and before the tails.
		receiverStoreHook = func(add func(*points.Points), addPoint func([]byte, float64, int64)) (func(*points.Points), func([]byte, float64, int64)) {
			index := os.Getenv("HANDOFF_CRASH_INDEX")
			if err := os.Remove(index); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(index, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(index, "block-unlink"), nil, 0600); err != nil {
				t.Fatal(err)
			}
			return add, addPoint
		}
	}
	app := New(os.Getenv("HANDOFF_CRASH_CONFIG"))
	if err := app.ParseConfig(); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(); err != nil {
		t.Fatal(err)
	}
	if stage == "after_pending_retirement" || stage == "during_pending_retirement" {
		// Periodic WAL sync is deliberately far away. Recovery must keep
		// both the previously persisted points and the following corrections.
		if app.pendingDone == nil {
			t.Fatal("expected a pending checkpoint")
		}
		select {
		case <-app.pendingDone:
		case <-time.After(5 * time.Second):
			t.Fatal("pending checkpoint retirement did not finish")
		}
		wantFailure := stage == "during_pending_retirement"
		if failed := app.pendingRecoveryFailures.Load() != 0; failed != wantFailure {
			t.Fatalf("checkpoint retirement failed = %t, want %t", failed, wantFailure)
		}
	}
	app.Persister.Stop()
	for _, p := range startupPoints(stamp, 2) {
		app.Cache.Add(p)
	}
	if err := app.syncInputLog(); err != nil {
		t.Fatal(err)
	}
	os.Exit(99)
}

func TestPredecessorCrashProcess(t *testing.T) {
	stage := os.Getenv("HANDOFF_OLD_CRASH_STAGE")
	if stage == "" {
		return
	}
	stamp, _ := strconv.ParseInt(os.Getenv("HANDOFF_CRASH_STAMP"), 10, 64)
	app := startIncrementalApp(t, os.Getenv("HANDOFF_CRASH_CONFIG"))
	awaitHandoffSnapshot(t, app)
	app.Persister.Stop()
	app.Persister = nil
	for phase := range 2 {
		for _, p := range predecessorPoints(stamp, phase) {
			app.Cache.Add(p)
		}
	}
	if err := app.syncInputLog(); err != nil {
		t.Fatal(err)
	}
	if stage == "before_dump" {
		os.Exit(99)
	}
	if stage == "during_warm" {
		checkpointWarmHook = func() { os.Exit(99) }
	}
	if stage == "during_dump" {
		checkpointDumpHook = func() {
			fmt.Println("CRASH_READY")
			_ = syscall.Kill(os.Getpid(), syscall.SIGSTOP)
		}
	}
	if err := app.DumpStop(); err != nil {
		t.Fatal(err)
	}
	if stage == "during_dump" {
		t.Fatal("dump completed before crash injection")
	}
	os.Exit(99)
}

func TestPredecessorCrashKeepsLoggedInput(t *testing.T) {
	parallelTestMatrix(t) // Crash stages own independent stores and process globals.
	for _, stage := range []string{"before_dump", "during_warm", "during_dump", "after_dump"} {
		t.Run(stage, func(t *testing.T) {
			if isolatedCrashTestProcess(t) {
				return
			}
			defer zapwriter.Test()()
			path, cfg := incrementalAppFixture(t)
			cfg.Dump.Enabled, cfg.Dump.Path, cfg.Dump.Format = true, t.TempDir(), "legacy"
			cfg.Whisper.OutOfOrder = true
			cfg.Cache.MaxSize = 0
			// A crash without a checkpoint discovers log-only names through the
			// next ordinary scan; do not use the fixture's one-hour scan period.
			cfg.Carbonserver.ScanFrequency = &Duration{100 * time.Millisecond}
			// The render poll must see newly recovered points on its next attempt.
			cfg.Carbonserver.QueryCacheEnabled = false
			cfg.InputLog.Enabled, cfg.InputLog.Path = true, filepath.Join(t.TempDir(), "log")
			cfg.InputLog.SegmentSize = 16 << 20
			writeSharedConfig(t, path, cfg)
			stamp := time.Now().Unix() - 10
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPredecessorCrashProcess$")
			cmd.Env = append(os.Environ(), "HANDOFF_OLD_CRASH_STAGE="+stage, "HANDOFF_CRASH_STAMP="+strconv.FormatInt(stamp, 10), "HANDOFF_CRASH_CONFIG="+path)
			if stage == "during_dump" {
				output, err := cmd.StdoutPipe()
				if err != nil {
					t.Fatal(err)
				}
				if err := cmd.Start(); err != nil {
					t.Fatal(err)
				}
				defer cmd.Process.Kill()
				scanner := bufio.NewScanner(output)
				ready := false
				for scanner.Scan() {
					if scanner.Text() == "CRASH_READY" {
						ready = true
						break
					}
				}
				if !ready {
					t.Fatal("child never entered dump", scanner.Err())
				}
				if _, err := os.Stat(filepath.Join(cfg.Dump.Path, recovery.ManifestName)); !os.IsNotExist(err) {
					t.Fatal("checkpoint was already published", err)
				}
				if err := cmd.Process.Kill(); err != nil {
					t.Fatal(err)
				}
				if err := cmd.Wait(); err == nil {
					t.Fatal("child did not crash")
				}
			} else {
				out, err := cmd.CombinedOutput()
				var processExit *exec.ExitError
				if !errors.As(err, &processExit) || processExit.ExitCode() != 99 {
					t.Fatalf("child: %v\n%s", err, out)
				}
			}
			// Only the successor enables capture; leave predecessor crash hooks
			// on their ordinary dump path.
			cfg.Dump.StoreInputHandoff = true
			cfg.Tcp.Enabled, cfg.Tcp.Listen = true, "127.0.0.1:0"
			writeSharedConfig(t, path, cfg)
			app := startIncrementalApp(t, path)
			want := map[string]map[int64]float64{}
			for phase := range 2 {
				for _, p := range predecessorPoints(stamp, phase) {
					if want[p.Metric] == nil {
						want[p.Metric] = map[int64]float64{}
					}
					for _, d := range p.Data {
						want[p.Metric][d.Timestamp] = d.Value
					}
				}
			}
			for name, values := range want {
				deadline := time.Now().Add(10 * time.Second)
				for {
					got := readSeriesOrEmpty(t, app.Carbonserver.HTTPListener().Addr().String(), name, stamp-4, stamp+1)
					if reflect.DeepEqual(got, values) {
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("logged input lost after", stage, name, got, values)
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
		})
	}
}

var startupCrashStages = []string{
	"before_append", "during_append", "after_write", "after_sync", "during_replay", "after_seal",
	"after_live", "during_pending_retirement", "after_pending_retirement", "direct_before_switch", "direct_during_seal",
	"direct_after_fence", "direct_after_switch", "direct_partial_retirement",
	"direct_full_retirement", "direct_next_epoch",
}

var startupCrashNames = []string{"handoff.metric", "tail.only"}

type startupCrashAnswer struct {
	archives []store.Archive
	render   string
}

// Several crash points should produce the same answer. The torn frame has
// only its first metric, and the next epoch adds writes after the old journal.
func startupCrashOracleCase(stage string) string {
	switch stage {
	case "before_append", "during_append", "direct_next_epoch":
		return stage
	}
	if strings.HasPrefix(stage, "direct_") {
		return "direct"
	}
	return "legacy"
}

func startupCrashAppFixture(t *testing.T, direct bool) (string, *Config) {
	t.Helper()
	const schema = "[all]\npattern = .*\nretentions = 1s:2m,5s:10m,30s:1h\n"
	path, cfg := newIncrementalAppConfig(t, schema)
	// App.Start sets GOMAXPROCS process-wide. Use the same value for each
	// concurrent recovery and for the setup apps that run before them.
	cfg.Common.MaxCPU = testAppCPUs
	cfg.Whisper.OutOfOrder = true
	// Keep migration paused with an unconverted source outside the test
	// metrics. Only the direct cases need originals for those metrics.
	seedIncrementalOriginals(t, cfg, "first")
	incrementalLease(t, cfg, 1, 0)
	if direct {
		primeStartupDirectIndex(t, cfg)
	}
	return path, cfg
}

func startupCrashSeed(t *testing.T, stamp int64, direct bool) *Config {
	t.Helper()
	path, cfg := startupCrashAppFixture(t, direct)
	// Clone only the mutable recovery state. The schema and the paused
	// migration source stay at their original paths for every crash stage.
	state := filepath.Join(filepath.Dir(path), "state")
	if err := os.Mkdir(state, 0700); err != nil {
		t.Fatal(err)
	}
	cfg.Whisper.StoreDir = filepath.Join(state, filepath.Base(cfg.Whisper.StoreDir))
	cfg.Carbonserver.FileListCache = filepath.Join(state, filepath.Base(cfg.Carbonserver.FileListCache))
	cfg.Dump.Enabled, cfg.Dump.Path, cfg.Dump.Format = true, filepath.Join(state, "dump"), "compact"
	if err := os.Mkdir(cfg.Dump.Path, 0700); err != nil {
		t.Fatal(err)
	}
	cfg.InputLog.Enabled, cfg.InputLog.Path = true, filepath.Join(state, "input-log")
	cfg.InputLog.SegmentSize = 16 << 20
	if direct {
		cfg.Tcp.Enabled, cfg.Tcp.Listen = true, "127.0.0.1:0"
		cfg.Dump.StoreInputHandoff = true
		cfg.InputLog.TruncateLag = Duration{0}
	}
	writeSharedConfig(t, path, cfg)
	old := startIncrementalApp(t, path)
	awaitHandoffSnapshot(t, old)
	if direct {
		convertStartupDirectIndex(t, old)
	}
	old.Persister.Stop()
	old.Persister = nil
	for _, p := range startupPoints(stamp, 0) {
		old.Cache.Add(p)
	}
	if err := old.DumpStop(); err != nil {
		t.Fatal(err)
	}
	old.Stop()
	// Each stage starts with the same serialized configuration that the
	// predecessor used. Parse it once before cloning private paths.
	cfg, err := ReadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func startupCrashOracle(t *testing.T, stamp int64, variant string) map[string]startupCrashAnswer {
	t.Helper()
	direct := strings.HasPrefix(variant, "direct")
	path, cfg := startupCrashAppFixture(t, direct)
	writeSharedConfig(t, path, cfg)
	ref := startIncrementalApp(t, path)
	defer ref.Stop()
	if direct {
		convertStartupDirectIndex(t, ref)
	}
	for phase := range 3 {
		if phase == 1 && variant == "before_append" {
			continue
		}
		for _, p := range startupPoints(stamp, phase) {
			if phase == 1 && variant == "during_append" && p.Metric == "tail.only" {
				continue
			}
			ref.Cache.Add(p)
		}
	}
	if variant == "direct_next_epoch" {
		for _, p := range directNextEpochPoints(stamp) {
			ref.Cache.Add(p)
		}
	}
	awaitStartupCrashDrain(t, ref)
	answers := make(map[string]startupCrashAnswer)
	for _, name := range startupCrashNames {
		awaitCapture(t, func() bool { return ref.Carbonserver.MetricExists(name) })
		answers[name] = readStartupCrashAnswer(t, ref, name, stamp)
	}
	return answers
}

func awaitStartupCrashDrain(t *testing.T, app *App) {
	t.Helper()
	awaitTestProgress(t, "crash recovery drain", func() bool {
		return app.Cache.IsEmpty() && app.Cache.PendingOutstanding() == 0
	}, func() any {
		cycles := int64(0)
		if log := app.inputLog.Load(); log != nil {
			cycles = log.Metrics().Cycles
		}
		return [3]int64{app.Cache.Size(), int64(app.Cache.PendingOutstanding()), cycles}
	})
}

func readStartupCrashAnswer(t *testing.T, app *App, name string, stamp int64) startupCrashAnswer {
	t.Helper()
	snapshot, err := app.MetricStore.Snapshot(t.Context(), name)
	if err != nil {
		t.Fatal(err)
	}
	listen := app.Carbonserver.HTTPListener().Addr().String()
	url := fmt.Sprintf("http://%s/render/?target=%s&from=%d&until=%d&format=json", listen, name, stamp-4, stamp+1)
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("render status %d: %s", resp.StatusCode, body)
	}
	return startupCrashAnswer{snapshot.Archives, string(body)}
}

func TestStartupInputCrashArchivesMatchUninterrupted(t *testing.T) {
	runLifecycleMatrix(t, "startup input crash recovery", testStartupInputCrashArchivesMatchUninterrupted)
}

func testStartupInputCrashArchivesMatchUninterrupted(t *testing.T) {
	// Each stage clones a closed predecessor and opens ephemeral listener
	// ports. Only stages with the same input sequence share an oracle.
	stamp := time.Now().Unix() - 10
	legacy := startupCrashSeed(t, stamp, false)
	direct := startupCrashSeed(t, stamp, true)
	type oracle struct {
		once    sync.Once
		answers map[string]startupCrashAnswer
	}
	oracles := make(map[string]*oracle)
	for _, stage := range startupCrashStages {
		variant := startupCrashOracleCase(stage)
		if oracles[variant] == nil {
			oracles[variant] = &oracle{}
		}
	}
	for _, stage := range startupCrashStages {
		t.Run(stage, func(t *testing.T) {
			early := startIsolatedTestsEarly && parallelTestMatrixEnabled()
			if !early {
				parallelTestMatrix(t)
			}
			seed := legacy
			if strings.HasPrefix(stage, "direct_") {
				seed = direct
			}
			path, cfg := cloneStartupCrashSeed(t, seed, stage)
			raw, err := os.ReadFile(filepath.Join(cfg.Dump.Path, recovery.ManifestName))
			if err != nil {
				t.Fatal(err)
			}
			var manifest recovery.Manifest
			if err := json.Unmarshal(raw, &manifest); err != nil {
				t.Fatal(err)
			}
			tail := filepath.Join(cfg.Dump.Path, recovery.TailName(manifest.WAL.Name))
			if err := os.WriteFile(tail, nil, 0600); err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestStartupInputCrashProcess$")
			cmd.Env = append(os.Environ(), "HANDOFF_CRASH_STAGE="+stage, "HANDOFF_CRASH_STAMP="+strconv.FormatInt(stamp, 10), "HANDOFF_CRASH_TAIL="+tail, "HANDOFF_CRASH_CONFIG="+path,
				"HANDOFF_CRASH_INDEX="+filepath.Join(cfg.Dump.Path, manifest.Index.Name),
				"GOMAXPROCS="+strconv.Itoa(cfg.Common.MaxCPU))
			runCrash := func() error {
				out, err := cmd.CombinedOutput()
				var processExit *exec.ExitError
				if !errors.As(err, &processExit) || processExit.ExitCode() != 99 {
					return fmt.Errorf("crash child: %w\n%s", err, out)
				}
				return nil
			}
			if early {
				// Each crash child has a private clone. Let it run while Go
				// schedules other tests. The recovery still takes a Go slot.
				done := make(chan error, 1)
				go func() {
					crashTestSlots <- struct{}{}
					defer func() { <-crashTestSlots }()
					done <- runCrash()
				}()
				t.Parallel()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			}
			variant := startupCrashOracleCase(stage)
			ref := oracles[variant]
			ref.once.Do(func() { ref.answers = startupCrashOracle(t, stamp, variant) })
			if ref.answers == nil {
				t.Fatalf("uninterrupted reference failed for %s", variant)
			}
			// A shared reference may take a slot of its own to build.
			limitCrashTest(t)
			if !early {
				if err := runCrash(); err != nil {
					t.Fatal(err)
				}
			}
			if stage == "during_pending_retirement" {
				index := filepath.Join(cfg.Dump.Path, manifest.Index.Name)
				if err := os.Remove(filepath.Join(index, "block-unlink")); err != nil {
					t.Fatal(err)
				}
				if err := os.Remove(index); err != nil {
					t.Fatal(err)
				}
				for _, source := range []recovery.File{manifest.Cache, manifest.WAL} {
					if _, err := os.Stat(filepath.Join(cfg.Dump.Path, source.Name)); !os.IsNotExist(err) {
						t.Fatalf("expected retirement to have unlinked %s: %v", source.Name, err)
					}
				}
			}
			sources, err := os.ReadDir(cfg.Dump.Path)
			if err != nil {
				t.Fatal(err)
			}
			var sourceNames []string
			for _, source := range sources {
				sourceNames = append(sourceNames, source.Name())
			}
			actual := New(path)
			if err := actual.ParseConfig(); err != nil {
				t.Fatal(err)
			}
			// Recovery runs alongside other tests in this process.
			actual.Config.Common.MaxCPU = testAppCPUs
			if err := actual.Start(); err != nil {
				t.Fatal(err)
			}
			defer actual.Stop()
			if strings.HasPrefix(stage, "direct_") && actual.startupInput != nil {
				awaitCapture(t, func() bool { return allCaptureLive(actual.startupInput) })
			}
			if stage != "after_live" && stage != "during_pending_retirement" && stage != "after_pending_retirement" && !directCrashHasInput(stage) {
				for _, p := range startupPoints(stamp, 2) {
					actual.Cache.Add(p)
				}
			}
			awaitStartupCrashDrain(t, actual)
			for _, name := range startupCrashNames {
				// Confirmation can precede asynchronous read index publication.
				awaitCapture(t, func() bool { return actual.Carbonserver.MetricExists(name) })
				want := ref.answers[name]
				got := readStartupCrashAnswer(t, actual, name, stamp)
				if !reflect.DeepEqual(got.archives, want.archives) {
					t.Fatalf("%s archives differ after %s (checkpoint attached: %t, sources before restart: %v):\ngot %+v\nwant %+v",
						name, stage, actual.pendingDone != nil, sourceNames, got.archives, want.archives)
				}
				if got.render != want.render {
					t.Fatalf("render body differs after %s:\ngot %s\nwant %s", stage, got.render, want.render)
				}
			}
		})
	}
}

func cloneStartupCrashSeed(t *testing.T, seed *Config, stage string) (string, *Config) {
	t.Helper()
	root := t.TempDir()
	state := filepath.Join(root, "state")
	if err := cloneCrashFixture(filepath.Dir(seed.Whisper.StoreDir), state); err != nil {
		t.Fatal(err)
	}
	cfg := *seed
	// Each crash subprocess has only a few points to write. Apply the
	// same scheduler cap as the isolated storage test processes.
	cfg.Common.MaxCPU = min(testAppCPUs, 2)
	cfg.Whisper.StoreDir = filepath.Join(state, filepath.Base(cfg.Whisper.StoreDir))
	cfg.Whisper.StoreMigrationControlFile = filepath.Join(root, filepath.Base(cfg.Whisper.StoreMigrationControlFile))
	cfg.Carbonserver.FileListCache = filepath.Join(state, filepath.Base(cfg.Carbonserver.FileListCache))
	cfg.Dump.Path = filepath.Join(state, filepath.Base(cfg.Dump.Path))
	cfg.InputLog.Path = filepath.Join(state, filepath.Base(cfg.InputLog.Path))
	if stage == "after_pending_retirement" || stage == "during_pending_retirement" {
		cfg.Whisper.StoreSyncInterval = &Duration{time.Hour}
	}
	incrementalLease(t, &cfg, 2, 0)
	path := filepath.Join(root, "go-carbon.conf")
	writeSharedConfig(t, path, &cfg)
	return path, &cfg
}

// startupReaderConn lets the real receiver consume deterministic input without
// OS socket buffers or wall-clock I/O deadlines. The reader owns no resources.
type startupReaderConn struct{ io.Reader }

func (*startupReaderConn) Write([]byte) (int, error)        { return 0, io.ErrClosedPipe }
func (*startupReaderConn) Close() error                     { return nil }
func (*startupReaderConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (*startupReaderConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (*startupReaderConn) SetDeadline(time.Time) error      { return nil }
func (*startupReaderConn) SetReadDeadline(time.Time) error  { return nil }
func (*startupReaderConn) SetWriteDeadline(time.Time) error { return nil }

type startupPointReader struct {
	name                string
	stamp               int64
	records, seq, bytes int
	offset              int
	buf                 []byte
}

func (r *startupPointReader) Read(dst []byte) (int, error) {
	if r.offset == len(r.buf) {
		r.buf, r.offset = r.buf[:0], 0
		if r.seq == r.records {
			return 0, io.EOF
		}
		for end := min(r.seq+256, r.records); r.seq < end; r.seq++ {
			r.buf = fmt.Appendf(r.buf, "%s %d %d\n", r.name, r.seq, r.stamp)
		}
	}
	n := copy(dst, r.buf[r.offset:])
	r.offset += n
	r.bytes += n
	return n, nil
}
