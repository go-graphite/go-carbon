package carbon

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/go-graphite/go-carbon/cache"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/recovery"
	"github.com/go-graphite/go-carbon/internal/restartcpu"
	"github.com/go-graphite/go-carbon/points"
	"github.com/lomik/zapwriter"
)

func TestRestartCPUHeadroomConfig(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		value   string
		want    float64
		invalid bool
	}{
		{"", 1.5, false},
		{"1.0", 1, false},
		{"1.5", 1.5, false},
		{"4.0", 4, false},
		{"0.0", 0, true},
		{"-1.0", 0, true},
		{"0.999", 0, true},
		{"4.001", 0, true},
		{"nan", 0, true},
		{"inf", 0, true},
		{"-inf", 0, true},
	} {
		name := tc.value
		if name == "" {
			name = "default"
		}
		t.Run(name, func(t *testing.T) {
			cfg := NewConfig()
			cfg.Whisper.StorageBackend = "pebble-chunk"
			body := "[whisper]\n"
			if tc.value != "" {
				body += "store-restart-cpu-headroom = " + tc.value + "\n"
			}
			if _, err := toml.Decode(body, cfg); err != nil {
				t.Fatal(err)
			}
			err := validateStorageConfig(cfg)
			if tc.invalid {
				if err == nil || !strings.Contains(err.Error(), "store-restart-cpu-headroom") {
					t.Fatalf("invalid headroom accepted or wrong validation: %v", err)
				}
			} else if err != nil || cfg.Whisper.StoreRestartCPUHeadroom != tc.want {
				t.Fatalf("headroom=%g want=%g validation=%v", cfg.Whisper.StoreRestartCPUHeadroom, tc.want, err)
			}
		})
	}
}

func TestRestartCPUAllowanceLogging(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}
	for _, fresh := range []bool{false, true} {
		t.Run(strconv.FormatBool(fresh), func(t *testing.T) {
			defer zapwriter.Test()()
			path, cfg := sharedAppConfig(t)
			cfg.Whisper.StoreMetadataCachePrewarm = true
			cfg.Whisper.StoreMetadataCacheSize = 1 << 20
			cfg.Whisper.StoreMetadataCachePrewarmCPUCores = 48
			cfg.Whisper.StoreRestartCPUHeadroom = 1.5
			if fresh {
				db, err := store.Open(cfg.Whisper.StoreDir, store.Options{CacheSize: 1 << 20, MemTableSize: 1 << 20})
				if err != nil {
					t.Fatal(err)
				}
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				host, _ := os.Hostname()
				data, err := json.Marshal(map[string]any{
					"Host":   host,
					"Steady": map[string]any{"At": time.Now().Add(-time.Minute), "Cores": 16},
				})
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(cfg.Whisper.StoreDir, "restart-cpu.json"), data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			writeSharedConfig(t, path, cfg)
			app := New(path)
			if err := app.ParseConfig(); err != nil {
				t.Fatal(err)
			}
			defer app.Stop()
			if _, err := app.startStorage(); err != nil {
				t.Fatal(err)
			}
			source, cores := `"fallback"`, "48"
			if fresh {
				source = `"configured"`
			}
			logs := zapwriter.TestString()
			if !strings.Contains(logs, "restart CPU allowance") || !logHas(logs, "source", source) || !logHas(logs, "headroom", "1.5") || !logHas(logs, "cores", cores) {
				t.Fatal("allowance log omitted selection", logs)
			}
			if strings.Contains(logs, "using conservative allowance") {
				t.Fatal("configured allowance was reported as the host-derived default", logs)
			}
		})
	}
}

// spec: A 1-metric saved metadata checkpoint loads while writeout, prefetch or the measured writeout floor is under pressure.
func TestPerfMetadataCheckpointLoadsAlongsideWriteout(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}
	const dir, name = "/checkpoint", "checkpoint.priority"
	opts := store.Options{MetadataCacheSize: 1 << 20, MetadataCacheCheckpoint: true, CacheSize: 1 << 20, MemTableSize: 1 << 20}
	seed := vfs.NewStrictMem()
	seedDB, err := store.Open(dir, opts.WithFS(seed))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if seedDB != nil {
			_ = seedDB.Close()
		}
	}()
	if _, err := seedDB.Create(context.Background(), store.MetricConfig{Name: name, Retentions: []store.Retention{{Step: 1, Count: 100}}, AggregationMethod: store.Average}); err != nil {
		t.Fatal(err)
	}
	if _, err := seedDB.Metadata(context.Background(), name); err != nil {
		t.Fatal(err)
	}
	closeErr := seedDB.Close()
	checkpointErr := seedDB.MetadataCheckpointError()
	seedDB = nil
	if closeErr != nil || checkpointErr != nil {
		t.Fatal(closeErr, checkpointErr)
	}

	// The checkpoint accelerates the cold writes that keep writeout below its
	// floor; deferring it behind them kept a production restart below the floor.
	for _, pressure := range []string{"writer", "prefetch", "floor"} {
		t.Run(pressure, func(t *testing.T) {
			fs := vfs.NewStrictMem()
			if ok, err := vfs.Clone(seed, fs, dir, dir, vfs.CloneSync); !ok || err != nil {
				t.Fatalf("clone checkpoint fixture: %v", err)
			}
			db, err := store.Open(dir, opts.WithFS(fs))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			synctest.Test(t, func(t *testing.T) {
				defer db.StopBackground()
				budget := restartcpu.NewWithCPU(48, func() float64 { return 0 })
				switch pressure {
				case "writer":
					budget.BeginWriteout()
					defer budget.EndWriteout()
				case "prefetch":
					budget.BeginPrefetch()
					defer budget.EndPrefetch()
				default:
					budget.ObserveWriteout(100, 0)
				}
				ready := make(chan struct{})
				close(ready)
				progress := new(store.PrewarmProgress)
				done := startMetadataPrewarm(db, whisperConfig{StoreMetadataCachePrewarm: true}, "test", nil, ready, progress, nil, budget)
				<-done
				if !db.MetadataCached(name) {
					t.Fatal("checkpoint did not load while writeout was under pressure")
				}
			})
		})
	}
}

func TestMetadataPrewarmCompletesRestartBudget(t *testing.T) {
	t.Parallel()
	db, err := store.Open(t.TempDir(), store.Options{MetadataCacheSize: 1 << 20, CacheSize: 1 << 20, MemTableSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	synctest.Test(t, func(t *testing.T) {
		defer db.StopBackground()
		budget := restartcpu.NewWithCPU(48, func() float64 { return 0 })
		ready, gate := make(chan struct{}), make(chan struct{})
		done := startMetadataPrewarm(db, whisperConfig{StoreMetadataCachePrewarm: true}, "test", nil, ready, nil, func() { close(gate) }, budget)
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("prewarm finished before input readiness")
		default:
		}
		close(ready)
		<-done
		select {
		case <-gate:
		default:
			t.Fatal("prewarm did not release the completion gate")
		}
		// Active remains true after 30 minutes unless production prewarm
		// completion called Warmed, including without a metadata checkpoint.
		time.Sleep(31 * time.Minute)
		if budget.Active() {
			t.Fatal("completed prewarm did not mark the restart budget warmed")
		}
		if err := budget.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

// spec: With a 100-point cache limit, restart CPU sampling accepts 2 ordinary buffered points after restore but rejects a 77-point backlog.
func TestPerfRestartHistoryState(t *testing.T) {
	core := cache.New()
	defer core.Stop()
	core.SetMaxSize(100)
	if err := core.SetWriteoutBatching(100, 960*time.Second); err != nil {
		t.Fatal(err)
	}
	restored := make(chan struct{})
	state := restartHistoryState(core, restored)
	core.Add(points.OnePoint("live", 1, time.Now().Unix()))
	if _, ready := state(); ready {
		t.Fatal("history admitted unfinished dump loading")
	}
	close(restored)
	core.Add(points.OnePoint("live", 2, time.Now().Unix()))
	if size, ready := state(); size != 2 || !ready || core.WriteoutReady("live") {
		t.Fatal("ordinary batching was mistaken for restoration", size, ready)
	}
	for range 75 {
		core.Add(points.OnePoint("live", 3, time.Now().Unix()))
	}
	if _, ready := state(); ready {
		t.Fatal("cache pressure was recorded as steady")
	}
}

func TestRestartHistoryWaitsForPendingConfirmation(t *testing.T) {
	_, path := intakeTailFixture(t, 2, 2, true, 1, 0)
	dir := filepath.Dir(path)
	bundle, err := recovery.OpenBundle(dir, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer bundle.Close()
	core := cache.New()
	defer core.Stop()
	if err := core.AttachPendingRecovery(bundle); err != nil {
		t.Fatal(err)
	}
	if err := core.SetWriteoutBatching(100, 1800*time.Second); err != nil {
		t.Fatal(err)
	}
	core.PauseStartupWriteout()
	core.ResumeStartupWriteout(time.Now())
	state := restartHistoryState(core, nil)
	drained := restartDrainState(core, nil)
	if _, ready := state(); ready || drained() {
		t.Fatal("unclaimed restoration was recorded as steady")
	}
	if err := core.RecoverPending(nil, 0); err != nil {
		t.Fatal(err)
	}
	for name := range core.MetricNames() {
		p, ok := core.PopNotConfirmed(name)
		if !ok {
			t.Fatal("restored metric missing", name)
		}
		if _, ready := state(); ready || drained() {
			t.Fatal("claimed or in-flight restoration was recorded as steady")
		}
		core.Confirm(p)
	}
	if _, ready := state(); !ready || !drained() {
		t.Fatal("confirmed restoration still blocked history")
	}
}

func TestRestartDrainAllowsOrdinaryGrowthAfterRestoration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		core := cache.New()
		defer core.Stop()
		core.SetMaxSize(0)
		if err := core.SetWriteoutBatching(100, 960*time.Second); err != nil {
			t.Fatal(err)
		}
		core.Add(points.OnePoint("live", 1, time.Now().Unix()))
		intakePoints := core.Size()
		restored := make(chan struct{})
		budget := restartcpu.NewWithCPU(24, func() float64 { return 0 })
		budget.SetDrain(restartDrainState(core, restored))
		budget.Warmed()
		time.Sleep(31 * time.Minute)
		if !budget.Active() {
			t.Fatal("unfinished dump loading lost pacing")
		}
		for range 100 {
			core.Add(points.OnePoint("live", 2, time.Now().Unix()))
		}
		if core.Size() <= intakePoints {
			t.Fatal("did not reproduce growth above intake-ready target")
		}
		close(restored)
		time.Sleep(time.Second)
		if budget.Active() {
			t.Fatal("ordinary growth kept restart CPU pacing active after restoration")
		}
	})
}
