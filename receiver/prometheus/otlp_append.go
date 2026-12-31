package prometheus

import (
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

const maxOTLPCreatedTimestampAge = int64(5 * time.Minute / time.Millisecond)

type otlpSeries struct {
	labels    []prom.Label
	series    prom.WriteSeries
	exemplars []publicprom.Exemplar
}

// otlpAppender buffers translated samples until the request reaches the
// remote-write validator. The sink owns the resulting batches after submission.
type otlpAppender struct {
	key        []byte
	byLabels   map[string]int
	series     []otlpSeries
	gauges     []otlpGaugeSeries
	aux        publicprom.AuxiliaryBatch
	metadata   map[publicprom.MetricMetadata]struct{}
	keepStarts bool
	exemplars  bool
}

var _ storage.AppenderV2 = (*otlpAppender)(nil)

func (a *otlpAppender) Append(_ storage.SeriesRef, ls labels.Labels, start, ts int64, value float64, h *histogram.Histogram, fh *histogram.FloatHistogram, opts storage.AppendV2Options) (storage.SeriesRef, error) {
	if !a.keepStarts || start <= 0 || start > ts || ts-start > maxOTLPCreatedTimestampAge {
		start = 0
	}
	a.key = ls.Bytes(a.key[:0])
	idx, found := a.byLabels[string(a.key)]
	if !found || start > 0 && start != a.series[idx].series.Created {
		idx = len(a.series)
		a.byLabels[string(a.key)] = idx
		row := otlpSeries{series: prom.WriteSeries{Created: start}}
		ls.Range(func(l labels.Label) { row.labels = append(row.labels, prom.Label{Name: l.Name, Value: l.Value}) })
		a.series = append(a.series, row)
	}
	row := &a.series[idx]
	if h == nil && fh == nil && len(row.series.Samples) == 0 {
		row.series.Data = append(row.series.Data, points.Point{Timestamp: ts, Value: value})
	} else {
		// Once a series carries a histogram, keep floats in the typed stream
		// so admission sees the original ordering of both sample types.
		for _, p := range row.series.Data {
			row.series.Samples = append(row.series.Samples, prom.SelectSample{Timestamp: p.Timestamp, Value: p.Value})
		}
		row.series.Data = nil
		sample := prom.SelectSample{Timestamp: ts, Value: value}
		if h != nil || fh != nil {
			sample.Histogram = &histogramwire.Histogram{Timestamp: ts, Int: h, Float: fh}
		}
		row.series.Samples = append(row.series.Samples, sample)
	}
	if a.exemplars {
		for _, e := range opts.Exemplars {
			item := publicprom.Exemplar{Timestamp: e.Ts, Value: e.Value}
			e.Labels.Range(func(l labels.Label) {
				item.Labels = append(item.Labels, publicprom.Label{Name: l.Name, Value: l.Value})
			})
			row.exemplars = append(row.exemplars, item)
		}
	}
	if opts.MetricFamilyName != "" {
		a.addMetadata(publicprom.MetricMetadata{
			Type:             publicprom.MetadataTypeNumber(string(opts.Metadata.Type)),
			MetricFamilyName: opts.MetricFamilyName,
			Help:             opts.Metadata.Help,
			Unit:             opts.Metadata.Unit,
		})
	}
	return 0, nil
}

func (a *otlpAppender) addMetadata(m publicprom.MetricMetadata) {
	if a.metadata == nil {
		a.metadata = make(map[publicprom.MetricMetadata]struct{})
	}
	if _, seen := a.metadata[m]; !seen {
		a.metadata[m] = struct{}{}
		appendMetadata(&a.aux, m)
	}
}

func (a *otlpAppender) collect(collector *writeSeriesCollector) publicprom.AuxiliaryBatch {
	for _, row := range a.gauges {
		collector.addTyped(row.labels, prom.WriteSeries{Data: row.data}, nil, &a.aux)
	}
	for _, row := range a.series {
		collector.addTyped(row.labels, row.series, row.exemplars, &a.aux)
	}
	return a.aux
}

func (*otlpAppender) Commit() error   { return nil }
func (*otlpAppender) Rollback() error { return nil }
