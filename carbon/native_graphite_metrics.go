package carbon

import (
	"fmt"
	"time"

	"github.com/go-graphite/go-carbon/helper"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2read"
	"github.com/prometheus/client_golang/prometheus"
)

const v2MetricsModule = "v2"

type v2Metric struct {
	name string
	kind prometheus.ValueType
	help string
}

type v2Metrics struct {
	owner      func() v2core.Observation
	reader     *v2read.Reader
	descs      []*prometheus.Desc
	registered bool
}

var v2OwnerMetrics = [...]v2Metric{
	{"seal_attempts_total", prometheus.CounterValue, "New native L0 publications attempted, excluding duplicate applications."},
	{"seals_total", prometheus.CounterValue, "Successful catalog-committed native L0 publications."},
	{"seal_errors_total", prometheus.CounterValue, "Failed native L0 publication attempts. Includes uncertain catalog commits that require reopen."},
	{"seal_seconds_total", prometheus.CounterValue, "Wall time in attempted native L0 publications, from staging preparation through visibility."},
	{"flushes_total", prometheus.CounterValue, "Native L0 runs successfully written, synced and renamed, before catalog publication."},
	{"flushed_points_total", prometheus.CounterValue, "Points in successfully flushed native L0 runs, before duplicate resolution during reads."},
	{"flushed_bytes_total", prometheus.CounterValue, "Encoded bytes in successfully flushed native L0 runs."},
	{"flush_seconds_total", prometheus.CounterValue, "Wall time in native L0 file flush attempts, including the directory sync."},
	{"pending_runs", prometheus.GaugeValue, "Catalog-committed native L0 runs waiting to be folded."},
	{"pending_points", prometheus.GaugeValue, "Points in catalog-committed native L0 runs before duplicate resolution."},
	{"pending_bytes", prometheus.GaugeValue, "Encoded bytes in catalog-committed native L0 runs."},
	{"rollup_published_through_seconds", prometheus.GaugeValue, "Exclusive Unix time fence of the last complete native rollup generation, or zero."},
	{"rollup_published_chunks", prometheus.GaugeValue, "Chunks in the last complete native rollup generation."},
	{"rollup_published_bytes", prometheus.GaugeValue, "Encoded bytes in the last complete native rollup generation."},
	{"rollup_target_through_seconds", prometheus.GaugeValue, "Exclusive Unix time fence of the incomplete rollup generation, or zero."},
	{"rollup_backlog_names", prometheus.GaugeValue, "Catalog names after the cursor of the incomplete rollup generation, or zero."},
}

var v2ReadMetrics = [...]v2Metric{
	{"read_calls_total", prometheus.CounterValue, "Native snapshot fetch calls, including errors and cancellation."},
	{"read_errors_total", prometheus.CounterValue, "Native snapshot fetch calls that returned an error."},
	{"read_seconds_total", prometheus.CounterValue, "Wall time in native snapshot fetch calls, including the consumer callback."},
	{"read_hits_total", prometheus.CounterValue, "Literal fetches of names owned by the native dictionary, even when the query range has no samples."},
	{"read_misses_total", prometheus.CounterValue, "Literal fetches whose names are absent from the native dictionary."},
}

func (app *App) startV2Metrics(owner func() v2core.Observation, reader *v2read.Reader) error {
	m := &v2Metrics{owner: owner, reader: reader}
	if app.Config.Prometheus.Enabled && app.PromRegisterer != nil {
		m.each(nil, func(metric v2Metric, _ float64) {
			m.descs = append(m.descs, prometheus.NewDesc(v2MetricsModule+"_"+metric.name, metric.help, nil, nil))
		})
		if err := app.PromRegisterer.Register(m); err != nil {
			return fmt.Errorf("register native archive metrics: %w", err)
		}
		m.registered = true
	}
	app.v2Metrics = m
	return nil
}

func (app *App) stopV2Metrics() {
	if m := app.v2Metrics; m != nil && m.registered {
		app.PromRegisterer.Unregister(m)
	}
	app.v2Metrics = nil
}

func (m *v2Metrics) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range m.descs {
		ch <- d
	}
}

func (m *v2Metrics) Collect(ch chan<- prometheus.Metric) {
	i := 0
	m.each(m.owner, func(metric v2Metric, value float64) {
		ch <- prometheus.MustNewConstMetric(m.descs[i], metric.kind, value)
		i++
	})
}

func (m *v2Metrics) Stat(send helper.StatCallback) {
	m.each(m.owner, func(metric v2Metric, value float64) { send(metric.name, value) })
}

// Use one schema and one conversion to base units for both exporters.
// Pass no sampler when building the descriptor set.
func (m *v2Metrics) each(owner func() v2core.Observation, emit func(v2Metric, float64)) {
	var o v2core.Observation
	var r v2read.Observation
	if owner != nil {
		o = owner()
		if m.reader != nil {
			r = m.reader.Observation()
		}
	}
	values := [...]float64{
		float64(o.SealAttempts), float64(o.Seals), float64(o.SealErrors), seconds(o.SealNanoseconds),
		float64(o.Flushes), float64(o.FlushedPoints), float64(o.FlushedBytes), seconds(o.FlushNanoseconds),
		float64(o.Pending.Segments), float64(o.Pending.Rows), float64(o.Pending.Bytes),
		float64(o.Rollup.PublishedThrough), float64(o.Rollup.PublishedChunks), float64(o.Rollup.PublishedBytes),
		float64(o.Rollup.TargetThrough), float64(o.Rollup.BacklogNames),
	}
	for i, metric := range v2OwnerMetrics {
		emit(metric, values[i])
	}
	if m.reader != nil {
		values := [...]float64{float64(r.Calls), float64(r.Errors), seconds(r.Nanoseconds), float64(r.Hits), float64(r.Misses)}
		for i, metric := range v2ReadMetrics {
			emit(metric, values[i])
		}
	}
}

func seconds(ns uint64) float64 { return float64(ns) / float64(time.Second) }
