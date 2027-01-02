package carbon

import (
	"bytes"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/go-graphite/go-carbon/buckyd"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// spec: Store maintenance waits for restart warm-up and pacing, with a 35-minute maximum wait.
func TestPerfStoreMaintenanceWarmup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, waitForBound := range []bool{false, true} {
			warmed := make(chan struct{})
			var pacing atomic.Bool
			pacing.Store(true)
			start := time.Now()
			gate := newStoreMaintenanceGate(warmed, pacing.Load, storeMaintenanceMaxWait)
			done := make(chan error, 1)
			go func() { done <- gate.wait(t.Context(), "test") }()
			synctest.Wait()
			assertMaintenancePending(t, done)
			if !waitForBound {
				pacing.Store(false)
				time.Sleep(time.Second)
				assertMaintenancePending(t, done)
				pacing.Store(true)
				close(warmed)
				time.Sleep(time.Second)
				assertMaintenancePending(t, done)
				pacing.Store(false)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if elapsed := time.Since(start); (waitForBound && elapsed != 35*time.Minute) || (!waitForBound && elapsed > 3*time.Second) {
				t.Fatalf("maintenance wait = %v (timeout case: %t)", elapsed, waitForBound)
			}
		}
	})
}

// spec: Without automatic budgeting the shared store budgets at most 320 MiB for its block cache and one memtable combined.
func TestPerfSharedStoreCacheDefaults(t *testing.T) {
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		cache, memtable := cfg.Whisper.StoreCacheSize, cfg.Whisper.StoreMemTableSize
		if cache <= 0 || memtable <= 0 || uint64(cache)+uint64(memtable) > 320<<20 {
			t.Fatalf("block cache %d bytes plus one memtable %d bytes must fit in 320 MiB", cache, memtable)
		}
	})
}

// spec: Metric-store index mutations trigger at most two refreshes per minute under sustained changes; a pending mutation is refreshed within a minute.
func TestPerfStoreIndexRefreshInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var refreshes atomic.Int64
		refresher := startIndexRefresher(func() error { refreshes.Add(1); return nil }, metricStoreIndexRefreshInterval)
		defer refresher.close()
		synctest.Wait()
		for range 12 {
			refresher.notify()
			time.Sleep(5 * time.Second)
			synctest.Wait()
		}
		if got := refreshes.Load(); got < 1 || got > 2 {
			t.Fatalf("sustained index changes caused %d refreshes in a minute, want 1–2", got)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		before := refreshes.Load()
		refresher.notify()
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := refreshes.Load() - before; got != 1 {
			t.Fatalf("single index change caused %d refreshes within a minute, want 1", got)
		}
	})
}

// spec: Default Buckyd transfer admission offers at least one slot per host CPU when transfers are otherwise unblocked.
func TestPerfBuckydAutomaticTransferConcurrency(t *testing.T) {
	db, err := store.Open("/store", store.Options{CacheSize: 1 << 20, MemTableSize: 1 << 20}.WithFS(vfs.NewMem()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		settings := cfg.Buckyd
		settings.TmpDir = t.TempDir()
		svc, err := buckyd.New(settings, db)
		if err != nil {
			t.Fatal(err)
		}
		if limit := svc.MaxTransfers(); limit < runtime.NumCPU() {
			t.Fatalf("daemon admits only %d transfers on %d CPUs", limit, runtime.NumCPU())
		}
	})
}

// spec: Prometheus reader cache budgets warn above 85% of the Go memory limit.
func TestPerfPromReadCacheWarningThreshold(t *testing.T) {
	app := New("")
	app.Config.Prometheus.Enabled = false
	app.Config.V2 = &v2Config{Enabled: true, PromReadOnly: true, PromHistory: &promHistoryConfig{
		Tenants: map[string]promHistoryTenantConfig{},
	}}
	var log bytes.Buffer
	logger := zap.New(zapcore.NewCore(zapcore.NewJSONEncoder(zapcore.EncoderConfig{}), zapcore.AddSync(&log), zap.WarnLevel))
	for _, budget := range []int64{85, 86} {
		app.Config.V2.PromHistory.Tenants["sample"] = promHistoryTenantConfig{FileBucket: "/history", IndexLookupCacheBytes: budget}
		app.reportPromReadMemoryBudget(100, logger)
		if (log.Len() > 0) != (budget == 86) {
			t.Fatalf("postings budget %d of 100 bytes: warning = %q", budget, log.String())
		}
	}
}
