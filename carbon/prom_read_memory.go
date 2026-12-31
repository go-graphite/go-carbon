package carbon

import (
	"fmt"
	"maps"
	"math"
	"os"
	"runtime/debug"
	"slices"

	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/lomik/zapwriter"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

// Keep at least 15% for the runtime, indexes and queries. A 620 MiB limit
// leaves 527 MiB for cache budgets, between the observed 512 MiB and 640 MiB
// history-only profiles. This is a startup diagnostic for configured caps.
const promReadCacheLimitPercent = 85

func (cfg *Config) promReadCacheBudgets() (total uint64, budgets []zap.Field) {
	v := cfg.V2
	add := func(name string, bytes int64) {
		if bytes > 0 {
			// A sum larger than the largest representable limit still warns.
			total += min(uint64(bytes), math.MaxUint64-total)
			budgets = append(budgets, zap.Int64(name, bytes))
		}
	}
	writable := cfg.PrometheusWritable()
	if writable || v.PromPartsPath != "" || v.PromPartsS3 != nil {
		o := v.promReaderOptions()
		add("v2.prom-postings-cache-bytes", o.PostingsCacheBytes)
		add("v2.prom-blocks-cache-bytes", o.BlocksCacheBytes)
		if writable || v.PromPartsPath != "" {
			add("matcher-cache", o.MatcherCacheBytes())
		}
		if !writable && v.PromPartsPath != "" {
			add("v2.prom-label-resident-bytes", o.MappedLabelHeapBudget())
		}
		if v.PromPartsS3 != nil || o.SparseIndexMinAge > 0 {
			add("sparse-frame-cache", prompart.SparseFrameCacheBytes)
		}
		if writable && v.PromPartsS3 != nil {
			add("sparse-s3-postings-cache", o.WritableS3PostingsCacheBytes())
		}
	}
	if v.PromHistory != nil {
		for _, tenant := range slices.Sorted(maps.Keys(v.PromHistory.Tenants)) {
			mount := v.PromHistory.Tenants[tenant]
			prefix := fmt.Sprintf("v2.prom-history.tenants.%q.", tenant)
			add(prefix+"index-lookup-cache-bytes", mount.IndexLookupCacheBytes)
			if mount.S3 != nil {
				add(prefix+"s3.page-cache-bytes", mount.S3.PageCacheBytes)
			}
		}
	}
	return total, budgets
}

func (app *App) startPromReadMemoryBudget() {
	app.reportPromReadMemoryBudget(debug.SetMemoryLimit(-1), zapwriter.Logger("config"))
}

func (app *App) reportPromReadMemoryBudget(limit int64, logger *zap.Logger) {
	cfg := app.Config
	if !cfg.PrometheusReadOnly() && !cfg.PrometheusWritable() {
		return
	}
	total, budgets := cfg.promReadCacheBudgets()
	threshold := limit/100*promReadCacheLimitPercent + limit%100*promReadCacheLimitPercent/100
	if limit != math.MaxInt64 && total > uint64(threshold) {
		source := "runtime"
		switch {
		case cfg.memoryLimit > 0 && cfg.memoryBudget > 0:
			source = "memory-budget"
		case cfg.memoryLimit > 0:
			source = "host/cgroup default"
		case os.Getenv("GOMEMLIMIT") != "":
			source = "GOMEMLIMIT"
		}
		logger.Warn("Prometheus read cache budgets leave little room under the Go memory limit",
			zap.Uint64("cache_budget_bytes", total),
			zap.Int64("go_memory_limit", limit),
			zap.String("go_memory_limit_source", source),
			zap.Int("cache_limit_percent", promReadCacheLimitPercent),
			zap.Dict("cache_budgets_bytes", budgets...),
		)
	}
	if cfg.Prometheus.Enabled && app.PromRegisterer != nil {
		m := &promReadMemoryMetrics{cacheBytes: total, limitBytes: limit, writable: cfg.PrometheusWritable()}
		if err := app.PromRegisterer.Register(m); err != nil {
			logger.Error("register Prometheus read memory budget metrics", zap.Error(err))
			return
		}
		app.promReadMemory = m
	}
}

var (
	promReadCacheBudgetDesc = prometheus.NewDesc("prom_read_cache_budget_bytes",
		"Combined heap cache budget for active Prometheus readers at startup in bytes.", nil, nil)
	promReadSealedIndexDesc = prometheus.NewDesc("prom_read_sealed_index_mapped_bytes",
		"Page-rounded anonymous memory used by writable Prometheus sealed indexes in bytes.", nil, nil)
	promReadMemoryLimitDesc = prometheus.NewDesc("prom_read_go_memory_limit_bytes",
		"Effective Go soft memory limit at Prometheus reader startup in bytes.", nil, nil)
)

type promReadMemoryMetrics struct {
	cacheBytes uint64
	limitBytes int64
	writable   bool
}

func (m *promReadMemoryMetrics) Describe(ch chan<- *prometheus.Desc) {
	ch <- promReadCacheBudgetDesc
	ch <- promReadMemoryLimitDesc
	if m.writable {
		ch <- promReadSealedIndexDesc
	}
}

func (m *promReadMemoryMetrics) Collect(ch chan<- prometheus.Metric) {
	ch <- prometheus.MustNewConstMetric(promReadCacheBudgetDesc, prometheus.GaugeValue, float64(m.cacheBytes))
	ch <- prometheus.MustNewConstMetric(promReadMemoryLimitDesc, prometheus.GaugeValue, float64(m.limitBytes))
	if m.writable {
		ch <- prometheus.MustNewConstMetric(promReadSealedIndexDesc, prometheus.GaugeValue, float64(prompart.MappedFloatIndexBytes()))
	}
}
