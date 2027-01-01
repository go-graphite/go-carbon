package carbon

import (
	"bytes"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// Store maintenance waits for restart warm-up and pacing, with a 35-minute maximum wait.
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

// Without an automatic budget, the shared store defaults to a 256 MiB block cache and a 64 MiB memtable.
func TestPerfSharedStoreCacheDefaults(t *testing.T) {
	got := NewConfig().Whisper
	if got.StoreCacheSize != 256<<20 || got.StoreMemTableSize != 64<<20 {
		t.Fatalf("block cache = %d bytes, memtable = %d bytes", got.StoreCacheSize, got.StoreMemTableSize)
	}
}

// The metric-store index refresh interval defaults to 30 seconds.
func TestPerfStoreIndexRefreshInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var refreshes atomic.Int64
		refresher := startIndexRefresher(func() error { refreshes.Add(1); return nil }, metricStoreIndexRefreshInterval)
		defer refresher.close()
		synctest.Wait()
		for range 3 {
			refresher.notify()
		}
		time.Sleep(30*time.Second - time.Nanosecond)
		synctest.Wait()
		if got := refreshes.Load(); got != 0 {
			t.Fatalf("refreshes before 30 seconds = %d, want 0", got)
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if got := refreshes.Load(); got != 1 {
			t.Fatalf("refreshes at 30 seconds = %d, want 1", got)
		}
	})
}

// The daemon defaults to 0 for Buckyd's transfer concurrency, selecting its automatic cap.
func TestPerfBuckydAutomaticTransferConcurrency(t *testing.T) {
	if got := New("").Config.Buckyd.MaxTransfers; got != 0 {
		t.Fatalf("Buckyd transfer concurrency = %d, want automatic (0)", got)
	}
}

// Prometheus reader cache budgets warn above 85% of the Go memory limit.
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
