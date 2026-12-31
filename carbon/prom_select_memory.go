package carbon

import (
	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	"github.com/lomik/zapwriter"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

func (app *App) registerPromSelectMemory(budget *selectmem.Budget) {
	if !app.Config.Prometheus.Enabled || app.PromRegisterer == nil {
		return
	}
	m := &promSelectMemoryMetrics{budget: budget}
	if err := app.PromRegisterer.Register(m); err != nil {
		zapwriter.Logger("config").Error("register Prometheus Select memory metrics", zap.Error(err))
		return
	}
	app.promSelectMemory = m
}

type promSelectMemoryMetrics struct {
	budget *selectmem.Budget
}

var (
	promSelectLimit = prometheus.NewDesc("prom_select_memory_budget_bytes",
		"Shared Select memory reservation limit in bytes.", nil, nil)
	promSelectReserved = prometheus.NewDesc("prom_select_memory_reserved_bytes",
		"Bytes reserved by active Selects.", nil, nil)
	promSelectWaiting = prometheus.NewDesc("prom_select_memory_waiting_bytes",
		"Bytes requested for admission by queued Selects.", nil, nil)
	promSelectPeak = prometheus.NewDesc("prom_select_memory_peak_reserved_bytes",
		"Highest Select memory reservation since listener start in bytes.", nil, nil)
	promSelectOverflow = prometheus.NewDesc("prom_select_memory_overflow_bytes",
		"Accounted bytes over the reservation limit in an exclusive Select.", nil, nil)
	promSelectExclusive = prometheus.NewDesc("prom_select_memory_exclusive_total",
		"Select attempts admitted to exclusive materialization with overflow permitted.", nil, nil)
	promSelectStreamed = prometheus.NewDesc("prom_select_memory_streamed_total",
		"Selects that completed bounded wire materialization.", nil, nil)
	promSelectOversized = prometheus.NewDesc("prom_select_memory_oversized_total",
		"Selects that exceeded the memory envelope in exclusive admission.", nil, nil)
)

func (*promSelectMemoryMetrics) Describe(ch chan<- *prometheus.Desc) {
	ch <- promSelectLimit
	ch <- promSelectReserved
	ch <- promSelectWaiting
	ch <- promSelectPeak
	ch <- promSelectOverflow
	ch <- promSelectExclusive
	ch <- promSelectStreamed
	ch <- promSelectOversized
}

func (m *promSelectMemoryMetrics) Collect(ch chan<- prometheus.Metric) {
	s := m.budget.Stats()
	ch <- prometheus.MustNewConstMetric(promSelectLimit, prometheus.GaugeValue, float64(s.Limit))
	ch <- prometheus.MustNewConstMetric(promSelectReserved, prometheus.GaugeValue, float64(s.Reserved))
	ch <- prometheus.MustNewConstMetric(promSelectWaiting, prometheus.GaugeValue, float64(s.Waiting))
	ch <- prometheus.MustNewConstMetric(promSelectPeak, prometheus.GaugeValue, float64(s.Peak))
	ch <- prometheus.MustNewConstMetric(promSelectOverflow, prometheus.GaugeValue, float64(s.Overflow))
	ch <- prometheus.MustNewConstMetric(promSelectExclusive, prometheus.CounterValue, float64(s.Exclusive))
	ch <- prometheus.MustNewConstMetric(promSelectStreamed, prometheus.CounterValue, float64(s.Streamed))
	ch <- prometheus.MustNewConstMetric(promSelectOversized, prometheus.CounterValue, float64(s.Oversized))
}
