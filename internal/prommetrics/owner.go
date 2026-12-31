package prommetrics

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// WriteRoute is the bounded set of public owner write routes.
type WriteRoute string

const (
	RemoteWrite WriteRoute = "remote_write"
	OTLP        WriteRoute = "otlp"
)

// Rejection identifies the decision that discarded a point. Duplicate retries
// with identical values and intentionally omitted auxiliary data are separate
// from sample rejection.
type Rejection string

const (
	RateLimit        Rejection = "rate_limit"
	SeriesLimit      Rejection = "series_limit"
	InvalidLabels    Rejection = "invalid_labels"
	InvalidTime      Rejection = "invalid_timestamp"
	InvalidHistogram Rejection = "invalid_histogram"
	DuplicateTime    Rejection = "duplicate_timestamp"
	OutOfOrder       Rejection = "out_of_order"
	HistoryCutover   Rejection = "history_cutover"
)

// Owner holds the collectors shared by one owner's receiver and store.
type Owner struct {
	Retention            *Retention
	compact              *compactCatalogMetrics
	inflightRequestLimit prometheus.Gauge
	requestDuration      *prometheus.HistogramVec
	rejected             *prometheus.CounterVec
	partial              prometheus.Counter
	journalReceipt       *prometheus.HistogramVec
	visible              *prometheus.HistogramVec
	objectAttempts       *prometheus.CounterVec
	objectFailures       *prometheus.CounterVec
	objectSuccess        *prometheus.GaugeVec
	collectors           []prometheus.Collector

	inflightRequestBytesLimit prometheus.Gauge
	inflightRequestBytes      atomic.Pointer[atomic.Int64]
	instanceRejected          *prometheus.CounterVec
}

const (
	inflightRequestsReason     = "distributor_max_inflight_push_requests"
	inflightRequestBytesReason = "distributor_max_inflight_push_requests_bytes"
)

var durationBuckets = []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30}

func NewOwner(reg prometheus.Registerer) (*Owner, error) {
	m := &Owner{
		inflightRequestLimit: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "prom_write_inflight_request_limit",
			Help: "Maximum number of concurrent remote-write and OTLP requests admitted by the receiver.",
		}),
		inflightRequestBytesLimit: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "prom_write_inflight_request_bytes_limit",
			Help: "Maximum in-flight request body bytes (wire plus decompressed) shared by remote-write and OTLP. Zero disables the limit.",
		}),
		instanceRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cortex_distributor_instance_rejected_requests_total",
			Help: "Requests rejected for exceeding a per-instance limit.",
		}, []string{"reason"}),
		requestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "prom_write_request_duration_seconds",
			Help:    "Time from public Prometheus write handler entry through its final HTTP response.",
			Buckets: durationBuckets,
		}, []string{"route", "status_code"}),
		rejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "prom_write_rejected_points_total",
			Help: "Float samples and native histograms discarded by write validation or admission.",
		}, []string{"route", "reason"}),
		partial: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "prom_write_otlp_partial_success_total",
			Help: "OTLP write responses carrying partial success.",
		}),
		journalReceipt: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "prom_write_s3_journal_receipt_duration_seconds",
			Help:    "Time to obtain the S3 receipt for a request group, including retries.",
			Buckets: durationBuckets,
		}, []string{"outcome"}),
		visible: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "prom_write_arrival_to_visible_seconds",
			Help:    "Time from write handler entry until new points in the request become visible in the head.",
			Buckets: durationBuckets,
		}, []string{"route"}),
		objectAttempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "prom_s3_operation_attempts_total",
			Help: "S3 request attempts, including SDK retries and conditional responses.",
		}, []string{"operation", "method", "outcome"}),
		objectFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "prom_s3_operation_failures_total",
			Help: "Terminal S3 operation failures after retry and reconciliation.",
		}, []string{"operation", "outcome"}),
		objectSuccess: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "prom_s3_operation_last_success_timestamp_seconds",
			Help: "Unix time of the last successful S3 operation. A missing series means no success observed.",
		}, []string{"operation"}),
	}
	inflightBytes := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "prom_write_inflight_request_bytes",
		Help: "In-flight request body bytes reserved by the receiver when the byte limit is enabled.",
	}, func() float64 {
		if bytes := m.inflightRequestBytes.Load(); bytes != nil {
			return float64(bytes.Load())
		}
		return 0
	})
	m.instanceRejected.WithLabelValues(inflightRequestsReason)
	m.instanceRejected.WithLabelValues(inflightRequestBytesReason)
	m.collectors = []prometheus.Collector{m.inflightRequestLimit, m.inflightRequestBytesLimit, inflightBytes, m.instanceRejected,
		m.requestDuration, m.rejected, m.partial, m.journalReceipt,
		m.visible, m.objectAttempts, m.objectFailures, m.objectSuccess}
	for i, c := range m.collectors {
		if err := reg.Register(c); err != nil {
			for _, registered := range m.collectors[:i] {
				reg.Unregister(registered)
			}
			return nil, err
		}
	}
	for _, route := range []WriteRoute{RemoteWrite, OTLP} {
		for _, reason := range []Rejection{RateLimit, SeriesLimit, InvalidLabels, InvalidTime,
			InvalidHistogram, DuplicateTime, OutOfOrder, HistoryCutover} {
			m.rejected.WithLabelValues(string(route), string(reason))
		}
	}
	return m, nil
}

func (m *Owner) Unregister(reg prometheus.Registerer) {
	for _, c := range m.collectors {
		reg.Unregister(c)
	}
}

func (m *Owner) SetInflightRequestLimit(limit int) {
	if m != nil {
		m.inflightRequestLimit.Set(float64(limit))
	}
}

func (m *Owner) SetInflightRequestBytes(limit int64, current *atomic.Int64) {
	if m != nil {
		m.inflightRequestBytes.Store(current)
		m.inflightRequestBytesLimit.Set(float64(limit))
	}
}

func (m *Owner) RejectInflightRequestBytes() {
	if m != nil {
		m.instanceRejected.WithLabelValues(inflightRequestBytesReason).Inc()
	}
}

func (m *Owner) RejectInflightRequests() {
	if m != nil {
		m.instanceRejected.WithLabelValues(inflightRequestsReason).Inc()
	}
}

func (m *Owner) ObserveRequest(route WriteRoute, status string, elapsed time.Duration) {
	m.requestDuration.WithLabelValues(string(route), status).Observe(elapsed.Seconds())
}

func (m *Owner) Reject(route WriteRoute, reason Rejection, count int) {
	if m != nil && count > 0 {
		m.rejected.WithLabelValues(string(route), string(reason)).Add(float64(count))
	}
}

func (m *Owner) PartialSuccess() {
	if m != nil {
		m.partial.Inc()
	}
}

func (m *Owner) ObserveJournalReceipt(start time.Time, err error) {
	m.journalReceipt.WithLabelValues(operationOutcome(err)).Observe(time.Since(start).Seconds())
}

func (m *Owner) ObserveVisible(route WriteRoute, elapsed time.Duration) {
	m.visible.WithLabelValues(string(route)).Observe(elapsed.Seconds())
}

type arrivalKey struct{}

func WithArrival(ctx context.Context, start time.Time) context.Context {
	return context.WithValue(ctx, arrivalKey{}, start)
}

func Arrival(ctx context.Context) time.Time {
	start, _ := ctx.Value(arrivalKey{}).(time.Time)
	return start
}
