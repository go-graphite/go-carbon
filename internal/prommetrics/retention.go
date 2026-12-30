package prommetrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Retention reports one writable owner's latest remote retention plan.
type Retention struct {
	frontier, objects, bytes *prometheus.GaugeVec
	scan                     *prometheus.HistogramVec
	expiry                   prometheus.Gauge
}

// EnableRetention registers the collectors for enabled remote retention.
func (m *Owner) EnableRetention(reg prometheus.Registerer) error {
	r := &Retention{
		frontier: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "prom_s3_retention_frontier",
			Help: "Latest observed remote retention frontier by role.",
		}, []string{"frontier"}),
		objects: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "prom_s3_retention_candidate_objects",
			Help: "Number of objects in the latest observed remote retention plan.",
		}, []string{"kind"}),
		bytes: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "prom_s3_retention_candidate_bytes",
			Help: "Bytes in the latest observed remote retention plan.",
		}, []string{"kind"}),
		scan: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "prom_s3_retention_scan_duration_seconds",
			Help:    "Time to compute a remote retention plan.",
			Buckets: durationBuckets,
		}, []string{"outcome"}),
		expiry: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "prom_s3_retention_expiry_generations",
			Help: "Whole catalog generations in the latest expiry plan.",
		}),
	}
	collectors := []prometheus.Collector{r.frontier, r.objects, r.bytes, r.scan, r.expiry}
	for i, collector := range collectors {
		if err := reg.Register(collector); err != nil {
			for _, registered := range collectors[:i] {
				reg.Unregister(registered)
			}
			return err
		}
	}
	m.collectors = append(m.collectors, collectors...)
	m.Retention = r
	return nil
}

func (r *Retention) SetCatalogExpiry(beforeMS int64, generations int, bytes uint64) {
	if r == nil {
		return
	}
	r.frontier.WithLabelValues("retained_before_ms").Set(float64(beforeMS))
	r.bytes.WithLabelValues("catalog_expiry").Set(float64(bytes))
	r.expiry.Set(float64(generations))
}

func (r *Retention) SetFrontiers(journal, checkpoint, base, catalog uint64) {
	r.frontier.WithLabelValues("journal").Set(float64(journal))
	r.frontier.WithLabelValues("checkpoint").Set(float64(checkpoint))
	r.frontier.WithLabelValues("base").Set(float64(base))
	r.frontier.WithLabelValues("catalog").Set(float64(catalog))
}

func (r *Retention) SetCandidates(kind string, objects, bytes uint64) {
	r.objects.WithLabelValues(kind).Set(float64(objects))
	r.bytes.WithLabelValues(kind).Set(float64(bytes))
}

func (r *Retention) ObserveScan(start time.Time, err error) {
	if r != nil {
		r.scan.WithLabelValues(operationOutcome(err)).Observe(time.Since(start).Seconds())
	}
}
