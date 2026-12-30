package prommetrics

import (
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
)

type compactCatalogMetrics struct {
	target, through atomic.Uint64
	failures        prometheus.Counter
	retirementBytes *prometheus.GaugeVec
}

// EnableCompactCatalog registers metrics only for owners publishing archives.
func (m *Owner) EnableCompactCatalog(reg prometheus.Registerer) error {
	c := &compactCatalogMetrics{
		failures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "prom_s3_compact_catalog_publication_failures_total",
			Help: "Failed compact catalog publication passes.",
		}),
		retirementBytes: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "prom_s3_compact_seal_retirement_bytes",
			Help: "Loose seal bytes in the last compact retirement plan by state.",
		}, []string{"state"}),
	}
	lag := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "prom_s3_compact_catalog_frontier_lag",
		Help: "Difference in intake sequence between the local archive and published compact catalog.",
	}, func() float64 {
		through := c.through.Load()
		return float64(max(c.target.Load(), through) - through)
	})
	collectors := []prometheus.Collector{lag, c.failures, c.retirementBytes}
	for i, collector := range collectors {
		if err := reg.Register(collector); err != nil {
			for _, registered := range collectors[:i] {
				reg.Unregister(registered)
			}
			return err
		}
	}
	m.collectors = append(m.collectors, collectors...)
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

func (m *Owner) SetCompactSealRetirementBytes(covered, refused, eligible uint64) {
	if m.compact != nil {
		bytes := m.compact.retirementBytes
		bytes.WithLabelValues("covered").Set(float64(covered))
		bytes.WithLabelValues("refused").Set(float64(refused))
		bytes.WithLabelValues("eligible").Set(float64(eligible))
	}
}
