package carbon

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/go-graphite/go-carbon/cache"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/whisperio"
	"github.com/go-graphite/go-carbon/tags"
	"google.golang.org/grpc"
)

func checkPerfDefault[Value comparable](t *testing.T, get func(*Config) Value, want Value) {
	t.Helper()
	defaults := NewConfig()
	if got := get(defaults); got != want {
		t.Errorf("compiled default: got %+v, want %+v", got, want)
	}
	if _, err := toml.DecodeFile("../go-carbon.conf.example", defaults); err != nil {
		t.Fatal(err)
	}
	if got := get(defaults); got != want {
		t.Errorf("example config: got %+v, want %+v", got, want)
	}
}

// spec: Built-in and example Carbonlink configurations allow an idle read to hold a connection for at most 30 seconds.
func TestPerfCarbonlinkReadTimeout(t *testing.T) {
	config := NewConfig()
	check := func(label string) {
		t.Helper()
		timeout := config.Carbonlink.ReadTimeout
		if timeout == nil || timeout.Value() <= 0 || timeout.Value() > 30*time.Second {
			t.Fatalf("%s Carbonlink idle read deadline = %v, want a positive deadline of at most 30s", label, timeout)
		}
	}
	check("built-in")
	if _, err := toml.DecodeFile("../go-carbon.conf.example", config); err != nil {
		t.Fatal(err)
	}
	check("example")
}

func withPerfConfigs(t *testing.T, check func(*testing.T, *Config)) {
	t.Helper()
	t.Run("compiled", func(t *testing.T) { check(t, NewConfig()) })
	t.Run("example", func(t *testing.T) {
		cfg := NewConfig()
		if _, err := toml.DecodeFile("../go-carbon.conf.example", cfg); err != nil {
			t.Fatal(err)
		}
		check(t, cfg)
	})
}

// spec: Automatic compaction pacing covers modeled demand without exceeding twice that demand, and begins within an hour of startup.
func TestPerfAutomaticCompactionRate(t *testing.T) {
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		const demand = 64 << 20
		rate := demand * cfg.Whisper.StoreCompactionHeadroom
		warmup := cfg.Whisper.StoreCompactionWarmup.Value()
		if !(rate >= demand && rate <= 2*demand) || warmup < 0 || warmup > time.Hour {
			t.Fatalf("compaction funds %.0f bytes/s for %d bytes/s demand after %v; want 100–200%% within an hour", rate, demand, warmup)
		}
	})
}

// spec: Under continuous point updates, the shared-store WAL schedules between one and four sync opportunities per second.
func TestPerfStoreSyncInterval(t *testing.T) {
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		interval := cfg.Whisper.StoreSyncInterval.Value()
		if interval < time.Second/4 || interval > time.Second {
			t.Fatalf("WAL sync interval %v must amortize syncs but leave at most one second between opportunities", interval)
		}
	})
}

// spec: Time-bucket relayout protects a 200 GiB free-space reserve, budgets at most 32 GiB each for unreclaimed data and compaction debt, and leaves foreground CPU capacity on a four-thread host.
func TestPerfRelayoutPressure(t *testing.T) {
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		settings := cfg.Whisper
		free := settings.StoreTimeBucketsRelayoutMinFree
		debt := settings.StoreTimeBucketsRelayoutMaxDebt
		reclaim := settings.StoreTimeBucketsRelayoutReclaimBytes
		workers := settings.StoreTimeBucketsRelayoutWorkers
		const threads = 4
		if free < 200<<30 || debt <= 0 || debt > 32<<30 || reclaim <= 0 || reclaim > 32<<30 || workers <= 0 || workers >= threads {
			t.Fatalf("relayout reserve=%d debt=%d unreclaimed=%d workers=%d of %d threads", free, debt, reclaim, workers, threads)
		}
	})
}

// spec: Automatic native export admits up to 16 streams while leaving execution threads for ingestion and reserving at least three quarters of detected RAM outside transfer scratch, with a single-stream fallback.
func TestPerfNativeExportConcurrency(t *testing.T) {
	old := runtime.GOMAXPROCS(0)
	defer runtime.GOMAXPROCS(old)
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		for _, threads := range []int{1, 32, 64, 160} {
			runtime.GOMAXPROCS(threads)
			for _, ram := range []uint64{32 << 30, 160 << 30, 2 << 40} {
				streams := cfg.nativeExportConcurrency(func() (uint64, error) { return ram, nil })
				if streams == 1 {
					if threads >= 32 && ram >= 160<<30 {
						t.Fatalf("export serializes on a host with %d threads and %d bytes RAM", threads, ram)
					}
					continue
				}
				scratch := uint64(streams)*uint64(store.NativeExportMemoryPerStream) + uint64(cfg.Whisper.StoreNativeCombineMemory)
				if streams < 1 || streams > 16 || streams >= threads || scratch > ram/4 {
					t.Fatalf("%d streams use %d bytes of scratch on a %d-thread host with %d bytes RAM", streams, scratch, threads, ram)
				}
			}
		}
		if streams := cfg.nativeExportConcurrency(func() (uint64, error) { return 0, errors.New("unavailable") }); streams != 1 {
			t.Fatalf("unknown memory admits %d export streams, want serial fallback", streams)
		}
	})
}

// spec: Opt-in cold packing caps workers collectively at 1 MiB/s and 2% of one CPU, reserves at least 1 GiB of free disk, and starts at most one full sweep hourly.
func TestPerfColdPackDefaults(t *testing.T) {
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		options, err := store.NormalizeColdPack(coldPackOptions(cfg))
		if err != nil {
			t.Fatal(err)
		}
		cpu := float64(options.Workers) * options.CPUFraction
		if options.Mode != "off" || options.BytesPerSecond > 1<<20 || cpu > .02 || options.MinFreeBytes < 1<<30 || options.Interval < time.Hour {
			t.Fatalf("cold-pack budget: mode=%s bytes/s=%d CPU=%.3f free=%d sweep interval=%v", options.Mode, options.BytesPerSecond, cpu, options.MinFreeBytes, options.Interval)
		}
	})
}

// spec: Mutex profiling samples at most 100 events per million contentions while still collecting samples.
func TestPerfMutexSampling(t *testing.T) {
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		const contentions = 1_000_000
		fraction := cfg.Pprof.MutexProfileFraction
		if fraction <= 0 || float64(contentions)/float64(fraction) > 100 {
			t.Fatalf("mutex sampling denominator %d disables profiling or exceeds 100 expected samples per million events", fraction)
		}
	})
}

// spec: The example Graphite configuration cancels an ordinary API request stalled in a context-aware handler within 60 seconds.
func TestPerfCarbonserverRequestTimeout(t *testing.T) {
	cfg := NewConfig()
	if _, err := toml.DecodeFile("../go-carbon.conf.example", cfg); err != nil {
		t.Fatal(err)
	}
	cfg.Whisper.DataDir = t.TempDir()
	core := cache.New()
	t.Cleanup(core.Stop)
	app := &App{Config: cfg}
	if _, err := app.configureCarbonserver(core); err != nil {
		t.Fatal(err)
	}
	app.Carbonserver.SetNoServiceWhenIndexIsNotReady(false)
	const budget = time.Minute
	synctest.Test(t, func(t *testing.T) {
		started := time.Now()
		_, err := app.Carbonserver.UnaryServerRatelimitHandler()(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/carbonapi_v2_grpc.CarbonV2/Render"}, func(ctx context.Context, _ any) (any, error) {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(budget + time.Second):
				return nil, nil
			}
		})
		if elapsed := time.Since(started); err != context.DeadlineExceeded || elapsed > budget {
			t.Fatalf("stalled request ended after %v with %v, want deadline exceeded within %v", elapsed, err, budget)
		}
	})
}

// spec: Classic re-anchoring funds at most 250 paced repairs in five seconds apart from the initial burst, and lets an overdue write repair inline within 30 minutes of being deferred.
func TestPerfReanchorDefaults(t *testing.T) {
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		rate := cfg.Whisper.StoreClassicReanchorRate
		deferFor := cfg.Whisper.StoreClassicReanchorMaxDefer.Value()
		if !(rate > 0 && rate*5 <= 250) || deferFor <= 0 || deferFor > 30*time.Minute {
			t.Fatalf("re-anchor budgets %.2f repairs in five seconds with %v max deferral", rate*5, deferFor)
		}
	})
}

// spec: Legacy byte-triggered out-of-order maintenance schedules at most 5 compactions per second and amortizes each size-triggered rewrite over at least 64 KiB of sidecar data.
func TestPerfOOOCompactionDefaults(t *testing.T) {
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		settings := cfg.Whisper
		if settings.OutOfOrderCompactRate <= 0 || settings.OutOfOrderCompactRate > 5 || settings.OutOfOrderCompactThreshold < 64<<10 {
			t.Fatalf("legacy out-of-order budget: %d compactions/s, %d bytes per sidecar", settings.OutOfOrderCompactRate, settings.OutOfOrderCompactThreshold)
		}
	})
}

// spec: A classic shared-store fetch closes one shared iterator for its read view even when it reads multiple point groups.
func TestPerfFetchSharedIteratorDefault(t *testing.T) {
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		const name = "classic.iterator"
		const now = 1_000_000
		db, err := store.Open(t.TempDir(), store.Options{
			ExactBlocks: true, Continuation: &whisperio.ContinuationCodec{},
			FetchSharedIterator: cfg.Whisper.StoreFetchSharedIterator,
			CacheSize:           1 << 20, MemTableSize: 1 << 20,
			Now: func() time.Time { return time.Unix(now, 0) },
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		})
		ctx := t.Context()
		if _, err := db.Create(ctx, store.MetricConfig{Name: name, Retentions: []store.Retention{{Step: 1, Count: 4096}}, AggregationMethod: store.Average}); err != nil {
			t.Fatal(err)
		}
		if err := db.UpdateMany(ctx, name, []store.Point{{Timestamp: now - 2048, Value: 1}, {Timestamp: now - 1, Value: 2}}); err != nil {
			t.Fatal(err)
		}
		before := db.FetchTimings()
		series, err := db.Fetch(ctx, name, now-2048, now)
		if err != nil || series == nil {
			t.Fatalf("fetch = %v, %v", series, err)
		}
		if closes := db.FetchTimings().IteratorClose.Calls - before.IteratorClose.Calls; closes != 1 {
			t.Fatalf("classic fetch closed %d shared iterators, want one for the read view", closes)
		}
	})
}

// spec: Ten thousand ordinary tagged updates enqueue at most 100 refreshes, and an immediate update still enqueues its own refresh.
func TestPerfTagUpdateInterval(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	t.Cleanup(server.Close)
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		queue := tags.New(&tags.Options{
			LocalPath: filepath.Join(t.TempDir(), "tags"), TagDBChunkSize: 1000,
			TagDB: server.URL, TagDBTimeout: time.Second,
			TagDBUpdateInterval: cfg.Tags.TagDBUpdateInterval,
		})
		t.Cleanup(queue.Stop)
		for index := range 10_000 {
			queue.Add(fmt.Sprintf("metric;index=%d", index), false)
		}
		refreshes := func() float64 {
			var count float64
			queue.Stat(func(name string, value float64) {
				if name == "queuePutCount" {
					count = value
				}
			})
			return count
		}
		if count := refreshes(); count < 1 || count > 100 {
			t.Errorf("10,000 ordinary updates queued %.0f refreshes, want 1–100", count)
		}
		queue.Add("metric;index=immediate", true)
		if count := refreshes(); count != 1 {
			t.Errorf("immediate update queued %.0f refreshes, want 1", count)
		}
	})
}
