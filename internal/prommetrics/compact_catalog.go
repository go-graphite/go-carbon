package prommetrics

import (
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
)

type compactCatalogMetrics struct {
	target, through atomic.Uint64
	failures        prometheus.Counter
}

// EnableCompactCatalog registers metrics only for owners publishing archives.
func (m *Owner) EnableCompactCatalog(reg prometheus.Registerer) error {
	c := &compactCatalogMetrics{
		failures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "prom_s3_compact_catalog_publication_failures_total",
			Help: "Failed compact catalog publication passes.",
		}),
	}
	lag := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "prom_s3_compact_catalog_frontier_lag",
		Help: "Difference in intake sequence between the local archive and published compact catalog.",
	}, func() float64 {
		through := c.through.Load()
		return float64(max(c.target.Load(), through) - through)
	})
	if err := reg.Register(lag); err != nil {
		return err
	}
	if err := reg.Register(c.failures); err != nil {
		reg.Unregister(lag)
		return err
	}
	m.collectors = append(m.collectors, lag, c.failures)
	m.compact = c
	return nil
}

func (m *Owner) SetCompactCatalogTarget(last uint64) {
	if m.compact != nil {
		m.compact.target.Store(last)
	}
}

func (m *Owner) SetCompactCatalogThrough(last uint64) {
	if m.compact != nil {
		m.compact.through.Store(last)
	}
}

func (m *Owner) CompactCatalogFailure() {
	if m.compact != nil {
		m.compact.failures.Inc()
	}
}
