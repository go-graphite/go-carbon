package carbon

import (
	"runtime"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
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

// The default Carbonlink read timeout is 30 seconds.
func TestPerfCarbonlinkReadTimeout(t *testing.T) {
	checkPerfDefault(t, func(cfg *Config) time.Duration { return cfg.Carbonlink.ReadTimeout.Value() }, 30*time.Second)
}

// Automatic compaction pacing defaults to 2 times the modeled rate and a 1-hour warm-up.
func TestPerfAutomaticCompactionRate(t *testing.T) {
	checkPerfDefault(t, func(cfg *Config) float64 { return cfg.Whisper.StoreCompactionHeadroom }, 2)
	checkPerfDefault(t, func(cfg *Config) time.Duration { return cfg.Whisper.StoreCompactionWarmup.Value() }, time.Hour)
}

// The shared store defaults to a 1-second WAL sync interval.
func TestPerfStoreSyncInterval(t *testing.T) {
	checkPerfDefault(t, func(cfg *Config) time.Duration { return cfg.Whisper.StoreSyncInterval.Value() }, time.Second)
}

// Time-bucket relayout defaults to reclaiming space after each 32 GiB of converted data.
func TestPerfRelayoutReclamation(t *testing.T) {
	checkPerfDefault(t, func(cfg *Config) int64 { return cfg.Whisper.StoreTimeBucketsRelayoutReclaimBytes }, 32<<30)
}

// Time-bucket relayout uses 1 worker by default.
func TestPerfRelayoutWorkers(t *testing.T) {
	checkPerfDefault(t, func(cfg *Config) int { return cfg.Whisper.StoreTimeBucketsRelayoutWorkers }, 1)
}

// Time-bucket relayout defaults to at least 200 GiB free and at most 32 GiB of compaction debt.
func TestPerfRelayoutPressure(t *testing.T) {
	checkPerfDefault(t, func(cfg *Config) int64 { return cfg.Whisper.StoreTimeBucketsRelayoutMinFree }, 200<<30)
	checkPerfDefault(t, func(cfg *Config) int64 { return cfg.Whisper.StoreTimeBucketsRelayoutMaxDebt }, 32<<30)
}

// The shared store defaults to 1 concurrent native import.
func TestPerfNativeImportConcurrency(t *testing.T) {
	checkPerfDefault(t, func(cfg *Config) int { return cfg.Whisper.StoreNativeImportConcurrency }, 1)
}

// Automatic native export allows up to 16 streams, at 1 per 8 execution threads and 17 GiB of scratch headroom per stream.
func TestPerfNativeExportConcurrency(t *testing.T) {
	checkPerfDefault(t, func(cfg *Config) int { return cfg.Whisper.StoreNativeExportConcurrency }, 0)
	cfg := NewConfig()
	old := runtime.GOMAXPROCS(64)
	defer runtime.GOMAXPROCS(old)
	if got := cfg.nativeExportConcurrency(func() (uint64, error) { return 2 << 40, nil }); got != 8 {
		t.Fatalf("64 execution threads admit %d export streams, want 8", got)
	}
	runtime.GOMAXPROCS(160)
	if got := cfg.nativeExportConcurrency(func() (uint64, error) { return 2 << 40, nil }); got != 16 {
		t.Fatalf("160 execution threads admit %d export streams, want 16", got)
	}
	if got := cfg.nativeExportConcurrency(func() (uint64, error) { return (144 << 30) - 1, nil }); got != 1 {
		t.Fatalf("less than 144 GiB of RAM admits %d export streams, want 1", got)
	}
	if got := cfg.nativeExportConcurrency(func() (uint64, error) { return 144 << 30, nil }); got != 2 {
		t.Fatalf("144 GiB of RAM admits %d export streams, want 2", got)
	}
}

// Opt-in cold packing defaults to 1 worker, 1 MiB/s, 2% of a CPU, 1 GiB of minimum free space, and 1 hour between sweeps.
func TestPerfColdPackDefaults(t *testing.T) {
	options, err := store.NormalizeColdPack(coldPackOptions(NewConfig()))
	if err != nil {
		t.Fatal(err)
	}
	if options.Mode != "off" || options.Workers != 1 || options.BytesPerSecond != 1<<20 || options.CPUFraction != 0.02 || options.MinFreeBytes != 1<<30 || options.Interval != time.Hour {
		t.Fatalf("unexpected cold-pack defaults: %+v", options)
	}
}

// The default mutex profile samples 1 in 10,000 contention events.
func TestPerfMutexSampling(t *testing.T) {
	checkPerfDefault(t, func(cfg *Config) int { return cfg.Pprof.MutexProfileFraction }, 10_000)
}

// The example Graphite HTTP request timeout is 60 seconds.
func TestPerfCarbonserverRequestTimeout(t *testing.T) {
	cfg := NewConfig()
	defined, err := toml.DecodeFile("../go-carbon.conf.example", cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !defined.IsDefined("carbonserver", "request-timeout") || cfg.Carbonserver.RequestTimeout.Value() != time.Minute {
		t.Fatal("example must explicitly set a 60-second carbonserver request timeout")
	}
}

// Classic re-anchoring defaults to 50 repairs per second with a maximum deferral of 30 minutes.
func TestPerfReanchorDefaults(t *testing.T) {
	checkPerfDefault(t, func(cfg *Config) float64 { return cfg.Whisper.StoreClassicReanchorRate }, 50)
	checkPerfDefault(t, func(cfg *Config) time.Duration { return cfg.Whisper.StoreClassicReanchorMaxDefer.Value() }, 30*time.Minute)
}

// Legacy out-of-order compaction defaults to 5 compactions per second at a 64 KiB sidecar size threshold, with point-based batching off.
func TestPerfOOOCompactionDefaults(t *testing.T) {
	checkPerfDefault(t, func(cfg *Config) int { return cfg.Whisper.OutOfOrderCompactRate }, 5)
	checkPerfDefault(t, func(cfg *Config) int64 { return cfg.Whisper.OutOfOrderCompactThreshold }, 64<<10)
	checkPerfDefault(t, func(cfg *Config) int { return cfg.Whisper.OutOfOrderCompactMinPoints }, 0)
}

// Classic shared-store fetches enable reuse of 1 iterator for the read view by default.
func TestPerfFetchSharedIteratorDefault(t *testing.T) {
	checkPerfDefault(t, func(cfg *Config) bool { return cfg.Whisper.StoreFetchSharedIterator }, true)
}

// The default tag update interval refreshes 1 in every 100 ordinary tagged updates.
func TestPerfTagUpdateInterval(t *testing.T) {
	checkPerfDefault(t, func(cfg *Config) uint64 { return cfg.Tags.TagDBUpdateInterval }, 100)
}
