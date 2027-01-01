package carbon

import (
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/points"
	"github.com/lomik/zapwriter"
)

func TestReloadConfigFailureDoesNotCommitQuotas(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}
	defer zapwriter.Test()()

	app, quota := newQuotaReloadApp(t, func(cfg *Config) {
		cfg.Carbonserver.QuotaUsageReportFrequency = &Duration{25 * time.Millisecond}
		cfg.Carbonserver.QueryRangeCacheEnabled = false
	})
	defer app.Stop()

	// Start with a permissive quota (100 metrics) and one existing metric so
	// new metrics are NOT throttled.
	quota("[/]\nmetrics=100\n")
	if err := app.ReloadConfig(); err != nil {
		t.Fatalf("initial permissive quota reload: %v", err)
	}
	server := app.Carbonserver
	app.Cache.Add(points.OnePoint("namespace.existing", 1, time.Now().Unix()-2))
	deadline := time.Now().Add(5 * time.Second)
	for !server.MetricExists("namespace.existing") {
		if time.Now().After(deadline) {
			t.Fatal("initial metric did not become visible")
		}
		time.Sleep(time.Millisecond)
	}
	if server.ShouldThrottleMetric(points.OnePoint("namespace.new", 1, 1), false) {
		t.Fatal("expected new metric to be allowed under metrics=100")
	}

	// Tighten quotas to metrics=1 AND introduce an invalid query-range-cache
	// setting in the config file so ReloadConfig fails.
	quota("[/]\nmetrics=1\n")
	badCfg, err := ReadConfig(app.ConfigFilename)
	if err != nil {
		t.Fatal(err)
	}
	badCfg.Carbonserver.QueryRangeCacheEnabled = true
	badCfg.Carbonserver.QueryRangeCacheSizeMB = 0
	badCfg.Carbonserver.QueryRangeCacheMutable = &Duration{10 * time.Minute}
	writeBatchingConfig(t, app.ConfigFilename, badCfg)

	prevEstimateCfg := app.quotaEstimateConfig.Load()
	err = app.ReloadConfig()
	if err == nil || !strings.Contains(err.Error(), "query range cache") {
		t.Fatalf("ReloadConfig() error = %v, want query range cache validation error", err)
	}
	if got := app.quotaEstimateConfig.Load(); got != prevEstimateCfg {
		t.Fatal("failed reload mutated quotaEstimateConfig")
	}

	// Allow enough time for any spurious quotaReload signal to be processed.
	time.Sleep(150 * time.Millisecond)
	if server.ShouldThrottleMetric(points.OnePoint("namespace.new", 1, 1), false) {
		t.Fatal("failed reload committed tightened metrics=1 quota")
	}
}
