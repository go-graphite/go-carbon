package prometheus

import (
	"cmp"
	"fmt"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/exemplar"
	"github.com/prometheus/prometheus/model/histogram"
)

func (c *writeSeriesCollector) addTyped(ls []prom.Label, series prom.WriteSeries, exemplars []publicprom.Exemplar, aux *publicprom.AuxiliaryBatch) {
	if len(series.Data)+len(series.Samples)+len(exemplars) == 0 {
		return
	}
	name, ls := c.seriesName(ls)
	if name == "" {
		c.metrics.Reject(c.route, prommetrics.InvalidLabels, len(series.Data)+len(series.Samples))
		return
	}
	series.Name = name
	for _, point := range series.Data {
		if !c.validTimestamp(ls, point.Timestamp) {
			c.metrics.Reject(c.route, prommetrics.InvalidTime, len(series.Data)+len(series.Samples))
			return
		}
	}
	for _, sample := range series.Samples {
		if !c.validTimestamp(ls, sample.Timestamp) {
			c.metrics.Reject(c.route, prommetrics.InvalidTime, len(series.Data)+len(series.Samples))
			return
		}
		if h := sample.Histogram; h != nil {
			var schema int32
			if h.Int != nil {
				schema = h.Int.Schema
			} else {
				schema = h.Float.Schema
			}
			if !histogram.IsExponentialSchema(schema) && !histogram.IsCustomBucketsSchema(schema) {
				c.metrics.Reject(c.route, prommetrics.InvalidHistogram, len(series.Data)+len(series.Samples))
				c.reject(fmt.Errorf("received a native histogram sample with an invalid schema: %d (err-mimir-invalid-native-histogram-schema)", schema))
				return
			}
		}
	}
	if len(series.Data)+len(series.Samples) != 0 {
		c.batch = append(c.batch, series)
	}
	exemplars = slices.DeleteFunc(exemplars, func(e publicprom.Exemplar) bool {
		var n int
		for _, label := range e.Labels {
			n += utf8.RuneCountInString(label.Name) + utf8.RuneCountInString(label.Value)
		}
		return len(e.Labels) == 0 || n > exemplar.ExemplarMaxLabelSetLength ||
			e.Timestamp == 0 || e.Timestamp > c.now.Add(10*time.Minute).UnixMilli()
	})
	if len(exemplars) != 0 {
		slices.SortStableFunc(exemplars, func(a, b publicprom.Exemplar) int {
			return cmp.Compare(a.Timestamp, b.Timestamp)
		})
		labels := make([]publicprom.Label, 0, len(ls))
		for _, l := range ls {
			labels = append(labels, publicprom.Label{Name: l.Name, Value: l.Value})
		}
		aux.Series = append(aux.Series, publicprom.ExemplarSeries{Labels: labels, Exemplars: exemplars})
	}
}

// OTLP retains its original metadata validation until it adopts tenant admission.
func appendMetadata(aux *publicprom.AuxiliaryBatch, m publicprom.MetricMetadata) {
	var collector writeSeriesCollector
	collector.appendMetadata(aux, m)
}

func (c *writeSeriesCollector) appendMetadata(aux *publicprom.AuxiliaryBatch, m publicprom.MetricMetadata) {
	maxLength := 1024
	if c.metadataLength != nil {
		maxLength = *c.metadataLength
		switch {
		case m.MetricFamilyName == "":
			c.reject(fmt.Errorf("received a metric metadata with no metric name (err-mimir-metadata-missing-metric-name)"))
			return
		case len(m.MetricFamilyName) > maxLength:
			c.reject(fmt.Errorf("received a metric metadata whose metric name length exceeds the limit, metric name: '%.200s' (err-mimir-metric-name-too-long)"+tenantLimitHelp, m.MetricFamilyName, "validation.max-metadata-length"))
			return
		case len(m.Unit) > maxLength:
			c.reject(fmt.Errorf("received a metric metadata whose unit name length exceeds the limit, unit: '%.200s' metric name: '%.200s' (err-mimir-unit-too-long)"+tenantLimitHelp, m.Unit, m.MetricFamilyName, "validation.max-metadata-length"))
			return
		}
	} else if m.MetricFamilyName == "" || len(m.MetricFamilyName) > maxLength || len(m.Unit) > maxLength {
		return
	}
	if len(m.Help) > maxLength {
		n := maxLength
		for n > 0 && !utf8.RuneStart(m.Help[n]) {
			n--
		}
		m.Help = m.Help[:n]
	}
	aux.Metadata = append(aux.Metadata, m)
}
