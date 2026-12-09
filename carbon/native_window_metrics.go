package carbon

import (
	"github.com/go-graphite/go-carbon/buckyd"
	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/prometheus/client_golang/prometheus"
)

type nativeWindowCollector struct {
	store   *chunkstore.Store
	service *buckyd.Service
}

type nativeWindowMetric struct {
	desc  *prometheus.Desc
	value func(chunkstore.NativeWindowStats) float64
}

func windowCounter(name, help string, value func(chunkstore.NativeWindowStats) float64) nativeWindowMetric {
	return nativeWindowMetric{prometheus.NewDesc("store_native_window_"+name+"_total", help, nil, nil), value}
}

var nativeWindowMetrics = []nativeWindowMetric{
	windowCounter("direct_ranges", "Fresh native window ranges durably published by direct execution.", func(s chunkstore.NativeWindowStats) float64 { return float64(s.Ranges) }),
	windowCounter("direct_names", "Ordinals processed by the direct per-name executor.", func(s chunkstore.NativeWindowStats) float64 { return float64(s.Names) }),
	windowCounter("direct_resolved_names", "Fresh names with cells copied or proven complete by direct execution.", func(s chunkstore.NativeWindowStats) float64 { return float64(s.Resolved) }),
	windowCounter("direct_copied_names", "Fresh names with donor cells copied by direct execution.", func(s chunkstore.NativeWindowStats) float64 { return float64(s.Copies) }),
	windowCounter("direct_complete_names", "Fresh names whose selected cells were proven complete.", func(s chunkstore.NativeWindowStats) float64 { return float64(s.Complete) }),
	windowCounter("direct_stock_names", "Ordinals evaluated with the stock per-name oracle.", func(s chunkstore.NativeWindowStats) float64 { return float64(s.StockNames) }),
	windowCounter("direct_protected_names", "Ordinals deferred for a protected out-of-window owner.", func(s chunkstore.NativeWindowStats) float64 { return float64(s.Protected) }),
	windowCounter("direct_expired_only_names", "Ordinals with expired aliases and no directly copied cells.", func(s chunkstore.NativeWindowStats) float64 { return float64(s.ExpiredOnly) }),
	windowCounter("direct_retries", "Uncommitted plans that hit a target change or reservation conflict.", func(s chunkstore.NativeWindowStats) float64 { return float64(s.Retries) }),
	windowCounter("direct_plan_seconds", "Seconds spent planning candidate native window ranges.", func(s chunkstore.NativeWindowStats) float64 { return s.PlanSeconds }),
	windowCounter("direct_commit_seconds", "Seconds spent publishing durable direct window batches.", func(s chunkstore.NativeWindowStats) float64 { return s.CommitSeconds }),
	windowCounter("direct_commit_bytes", "Encoded bytes durably published in direct window batches.", func(s chunkstore.NativeWindowStats) float64 { return float64(s.CommitBytes) }),
	windowCounter("direct_stripe_seconds", "Seconds holding shared metric stripes while installing reservations.", func(s chunkstore.NativeWindowStats) float64 { return s.StripeSeconds }),
	windowCounter("direct_reservation_seconds", "Seconds holding exact-name reservations for direct publication.", func(s chunkstore.NativeWindowStats) float64 { return s.ReservationSeconds }),
	windowCounter("shadow_ranges", "Fresh ranges whose shadow archive and receipt comparison completed.", func(s chunkstore.NativeWindowStats) float64 { return float64(s.ShadowRanges) }),
	windowCounter("shadow_names", "Names compared by shadow execution.", func(s chunkstore.NativeWindowStats) float64 { return float64(s.ShadowNames) }),
	windowCounter("shadow_differences", "Archive or receipt discrepancies found by shadow execution.", func(s chunkstore.NativeWindowStats) float64 { return float64(s.ShadowDifferences) }),
	windowCounter("shadow_errors", "Shadow ranges that could not be fully compared.", func(s chunkstore.NativeWindowStats) float64 { return float64(s.ShadowErrors) }),
	windowCounter("shadow_stock_names", "Shadow ordinals requiring the stock per-name oracle.", func(s chunkstore.NativeWindowStats) float64 { return float64(s.ShadowStockNames) }),
	windowCounter("shadow_batch_bytes", "Encoded bytes in validated unpublished shadow batches.", func(s chunkstore.NativeWindowStats) float64 { return float64(s.ShadowBatchBytes) }),
}

var (
	nativeWindowFallbackDesc = prometheus.NewDesc("store_native_window_direct_stock_reason_names_total", "Ordinals evaluated with the stock oracle by fallback reason.", []string{"reason"}, nil)
	nativeWindowModeDesc     = prometheus.NewDesc("store_native_window_canary_mode", "One for the configured native window mode.", []string{"mode"}, nil)
	nativeWindowRangesDesc   = prometheus.NewDesc("store_native_window_canary_remaining_ranges", "Remaining native window range admissions.", nil, nil)
	nativeWindowSecondsDesc  = prometheus.NewDesc("store_native_window_canary_remaining_seconds", "Seconds remaining in the native window canary.", nil, nil)
	nativeWindowPausedDesc   = prometheus.NewDesc("store_native_window_canary_paused", "One when the native window health gate is paused.", nil, nil)
)

func (nativeWindowCollector) Describe(out chan<- *prometheus.Desc) {
	for _, metric := range nativeWindowMetrics {
		out <- metric.desc
	}
	out <- nativeWindowFallbackDesc
	out <- nativeWindowModeDesc
	out <- nativeWindowRangesDesc
	out <- nativeWindowSecondsDesc
	out <- nativeWindowPausedDesc
}

func (c nativeWindowCollector) Collect(out chan<- prometheus.Metric) {
	stats, status := c.store.NativeWindowStats(), c.service.NativeWindowCanaryStatus()
	for _, metric := range nativeWindowMetrics {
		out <- prometheus.MustNewConstMetric(metric.desc, prometheus.CounterValue, metric.value(stats))
	}
	for reason, names := range stats.StockReasons {
		out <- prometheus.MustNewConstMetric(nativeWindowFallbackDesc, prometheus.CounterValue, float64(names), reason)
	}
	out <- prometheus.MustNewConstMetric(nativeWindowModeDesc, prometheus.GaugeValue, 1, status.Mode)
	out <- prometheus.MustNewConstMetric(nativeWindowRangesDesc, prometheus.GaugeValue, float64(status.RemainingRanges))
	out <- prometheus.MustNewConstMetric(nativeWindowSecondsDesc, prometheus.GaugeValue, status.RemainingSeconds)
	paused := 0.0
	if status.Paused {
		paused = 1
	}
	out <- prometheus.MustNewConstMetric(nativeWindowPausedDesc, prometheus.GaugeValue, paused)
}
