package carbon

import (
	"bytes"
	"encoding/json"
	"maps"
	"math"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func TestPromReadMemoryBudget(t *testing.T) {
	const mib = 1 << 20
	for _, tc := range []struct {
		name                string
		pages, otherLookups int64
		limit               int64
		off, classic        bool
		metricsOff          bool
		source              string
	}{
		{name: "below", pages: 384 * mib, limit: 620 * mib},
		{name: "at threshold", pages: 399 * mib, limit: 620 * mib},
		{name: "over threshold by one byte", pages: 399*mib + 1, limit: 620 * mib, source: "GOMEMLIMIT"},
		{name: "above", pages: 512 * mib, limit: 620 * mib, source: "GOMEMLIMIT"},
		{name: "tenant totals", pages: 384 * mib, otherLookups: 32 * mib, limit: 620 * mib, source: "GOMEMLIMIT"},
		{name: "no limit", pages: 512 * mib, limit: math.MaxInt64},
		{name: "zero limit", pages: 512 * mib, source: "GOMEMLIMIT"},
		{name: "read path off", pages: 512 * mib, limit: 620 * mib, off: true},
		{name: "classic defaults", limit: 620 * mib, classic: true},
		{name: "metrics disabled", pages: 512 * mib, limit: 620 * mib, metricsOff: true, source: "GOMEMLIMIT"},
		{name: "memory-budget", pages: 512 * mib, limit: 620 * mib, source: "memory-budget"},
		{name: "host or cgroup default", pages: 512 * mib, limit: 620 * mib, source: "host/cgroup default"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := New("")
			cfg := app.Config
			if !tc.classic {
				cfg.Prometheus.Enabled = !tc.metricsOff
				cfg.V2 = &v2Config{
					Enabled: !tc.off, PromReadOnly: true,
					// These settings do not allocate caches for a history-only reader.
					PromBlocksCacheBytes: 32 * mib, PromPostingsCacheBytes: 32 * mib,
					PromHistory: &promHistoryConfig{Tenants: map[string]promHistoryTenantConfig{
						"s3.tenant": {
							IndexLookupCacheBytes: 128 * mib,
							S3: &promHistoryS3Config{
								PageCacheBytes: tc.pages, HeaderCacheBytes: 1 << 30,
								DiskPageCacheBytes: 8 << 30, IndexSectionsCacheBytes: 96 << 30,
							},
						},
						"file": {FileBucket: "/history", IndexLookupCacheBytes: tc.otherLookups},
					}},
				}
			}
			env := strconv.FormatInt(tc.limit, 10)
			switch tc.source {
			case "memory-budget":
				cfg.memoryLimit, cfg.memoryBudget = tc.limit, 1<<30
				env = ""
			case "host/cgroup default":
				cfg.memoryLimit = tc.limit
				env = ""
			}
			if tc.limit == math.MaxInt64 {
				env = "off"
			}
			t.Setenv("GOMEMLIMIT", env)
			app.PromRegisterer = app.PromRegistry
			var log bytes.Buffer
			logger := zap.New(zapcore.NewCore(zapcore.NewJSONEncoder(zapcore.EncoderConfig{
				LevelKey: "level", EncodeLevel: zapcore.LowercaseLevelEncoder,
			}), zapcore.AddSync(&log), zap.WarnLevel))
			app.reportPromReadMemoryBudget(tc.limit, logger)

			total := tc.pages + 128*mib + tc.otherLookups
			if tc.source == "" {
				if log.Len() != 0 {
					t.Fatalf("unexpected startup log: %s", &log)
				}
			} else {
				var warning struct {
					Level   string           `json:"level"`
					Total   int64            `json:"cache_budget_bytes"`
					Limit   int64            `json:"go_memory_limit"`
					Source  string           `json:"go_memory_limit_source"`
					Budgets map[string]int64 `json:"cache_budgets_bytes"`
				}
				if err := json.Unmarshal(log.Bytes(), &warning); err != nil {
					t.Fatalf("expected one warning, got %q: %v", &log, err)
				}
				want := map[string]int64{
					`v2.prom-history.tenants."s3.tenant".index-lookup-cache-bytes`: 128 * mib,
					`v2.prom-history.tenants."s3.tenant".s3.page-cache-bytes`:      tc.pages,
				}
				if tc.otherLookups != 0 {
					want[`v2.prom-history.tenants."file".index-lookup-cache-bytes`] = tc.otherLookups
				}
				if warning.Level != "warn" || warning.Total != total || warning.Limit != tc.limit ||
					warning.Source != tc.source || !maps.Equal(warning.Budgets, want) {
					t.Fatalf("unexpected warning: %+v", warning)
				}
			}

			var wantMetrics map[string]float64
			if !tc.off && !tc.classic && !tc.metricsOff {
				wantMetrics = map[string]float64{
					"prom_read_cache_budget_bytes":    float64(total),
					"prom_read_go_memory_limit_bytes": float64(tc.limit),
				}
			}
			checkPromReadMemoryGauges(t, app, wantMetrics)
		})
	}
}

func TestPromReadMemoryNativeCacheBudgets(t *testing.T) {
	const mib = 1 << 20
	for _, tc := range []struct {
		name string
		mode v2Config
		want uint64
	}{
		{"local", v2Config{PromPartsPath: "/parts"}, 64*mib + 256<<10},
		{"local sparse", v2Config{PromPartsPath: "/parts", PromSparseIndexMinAge: &Duration{time.Hour}}, 96*mib + 256<<10},
		{"S3", v2Config{PromPartsS3: &promPartsS3Config{CacheBytes: 10 << 30}}, 96 * mib},
		{"writable", v2Config{Prometheus: &promWriteConfig{}}, 64*mib + 256<<10},
		{"writable S3", v2Config{Prometheus: &promWriteConfig{}, PromPartsS3: &promPartsS3Config{}}, 96*mib + 256<<10},
		{"writable S3 with sharded postings", v2Config{Prometheus: &promWriteConfig{}, PromPartsS3: &promPartsS3Config{},
			PromCacheShards: 16}, 128*mib + 256<<10},
		{"labels without mapped index", v2Config{PromPartsPath: "/parts", PromLabelResidentBytes: 8 * mib}, 64*mib + 256<<10},
		{"labels with mapped index", v2Config{PromPartsPath: "/parts", PromUseImportedIndexes: true, PromLabelResidentBytes: 8 * mib},
			64*mib + 256<<10 + uint64(prompart.ReaderOptions{UseImportedIndexes: true, LabelResidentBytes: 8 * mib}.MappedLabelHeapBudget())},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &Config{V2: &tc.mode}
			cfg.V2.PromBlocksCacheBytes, cfg.V2.PromPostingsCacheBytes = 32*mib, 32*mib
			if total, _ := cfg.promReadCacheBudgets(); total != tc.want {
				t.Fatalf("cache budget = %d, want %d", total, tc.want)
			}
		})
	}
	cfg := &Config{V2: &v2Config{PromPartsPath: "/parts", PromBlocksCacheBytes: math.MaxInt64,
		PromPostingsCacheBytes: math.MaxInt64}}
	if total, _ := cfg.promReadCacheBudgets(); total != math.MaxUint64 {
		t.Fatalf("overflowing cache budget = %d, want saturation", total)
	}
}

func TestPromReadMemoryBudgetStartup(t *testing.T) {
	previous := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(previous) })
	t.Setenv("GOMEMLIMIT", "")
	root := t.TempDir()
	path := filepath.Join(root, "go-carbon.conf")
	config := `
[common]
memory-budget = "1GiB"
[whisper]
enabled = false
[tcp]
enabled = false
[udp]
enabled = false
[pickle]
enabled = false
[grpc]
enabled = false
[carbonlink]
enabled = false
[carbonserver]
enabled = true
listen = "127.0.0.1:0"
[prometheus]
enabled = true
[v2]
enabled = true
prom-read-only = true
[v2.prom-history.tenants.file]
index-lookup-cache-bytes = 134217728
file-bucket = ` + strconv.Quote(root)
	if err := os.WriteFile(path, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	app := New(path)
	if err := app.ParseConfig(); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(app.Stop)
	checkPromReadMemoryGauges(t, app, map[string]float64{
		"prom_read_cache_budget_bytes":    128 << 20,
		"prom_read_go_memory_limit_bytes": 751619276,
	})
	app.Stop()
	checkPromReadMemoryGauges(t, app, nil)
}

func checkPromReadMemoryGauges(t *testing.T, app *App, want map[string]float64) {
	t.Helper()
	families, err := app.PromRegistry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]float64)
	for _, family := range families {
		switch name := family.GetName(); name {
		case "prom_read_cache_budget_bytes", "prom_read_go_memory_limit_bytes":
			if len(family.Metric) != 1 || family.Metric[0].Gauge == nil {
				t.Fatalf("expected one gauge for %s", name)
			}
			got[name] = family.Metric[0].Gauge.GetValue()
		}
	}
	if !maps.Equal(got, want) {
		t.Fatalf("gauges = %v, want %v", got, want)
	}
}
