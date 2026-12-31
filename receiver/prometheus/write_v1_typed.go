package prometheus

import (
	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/prompb"
	"google.golang.org/protobuf/encoding/protowire"
)

func decodeTypedWriteV1(body []byte, collector *writeSeriesCollector, aux *publicprom.AuxiliaryBatch, exemplars bool) error {
	var req prompb.WriteRequest
	if err := req.Unmarshal(body); err != nil {
		return err
	}
	for unknown := req.XXX_unrecognized; len(unknown) != 0; {
		num, typ, n := protowire.ConsumeField(unknown)
		if n < 0 {
			return protowire.ParseError(n)
		}
		if num == 2 {
			if typ != protowire.VarintType {
				return wrongWriteWireType(typ, "Source")
			}
			_, _, tagLength := protowire.ConsumeTag(unknown)
			source, _ := protowire.ConsumeVarint(unknown[tagLength:n])
			collector.rule = source == 1
		}
		if num == 4 || num == 5 {
			return unexpectedRW2Field(num)
		}
		unknown = unknown[n:]
	}
	for _, m := range req.Metadata {
		collector.appendMetadata(aux, publicprom.MetricMetadata{
			Type: int32(m.Type), MetricFamilyName: m.MetricFamilyName, Help: m.Help, Unit: m.Unit,
		})
	}
	var ls []prom.Label
	for _, ts := range req.Timeseries {
		ls = ls[:0]
		for _, label := range ts.Labels {
			ls = append(ls, prom.Label{Name: label.Name, Value: label.Value})
		}
		start, err := seriesCreated(ts.XXX_unrecognized)
		if err != nil {
			return err
		}
		series := prom.WriteSeries{Created: start}
		if len(ts.Histograms) == 0 {
			series.Data = make([]points.Point, 0, len(ts.Samples))
			for _, s := range ts.Samples {
				series.Data = append(series.Data, points.Point{Timestamp: s.Timestamp, Value: s.Value})
			}
		} else {
			series.Samples = make([]prom.SelectSample, 0, len(ts.Samples)+len(ts.Histograms))
			for _, s := range ts.Samples {
				series.Samples = append(series.Samples, prom.SelectSample{Timestamp: s.Timestamp, Value: s.Value})
			}
			for _, raw := range ts.Histograms {
				h := &histogramwire.Histogram{Timestamp: raw.Timestamp}
				if raw.IsFloatHistogram() {
					h.Float = raw.ToFloatHistogram()
				} else {
					h.Int = raw.ToIntHistogram()
				}
				series.Samples = append(series.Samples, prom.SelectSample{Timestamp: raw.Timestamp, Histogram: h})
			}
		}
		var es []publicprom.Exemplar
		if exemplars {
			for _, raw := range ts.Exemplars {
				ex := publicprom.Exemplar{Value: raw.Value, Timestamp: raw.Timestamp}
				for _, label := range raw.Labels {
					ex.Labels = append(ex.Labels, publicprom.Label{Name: label.Name, Value: label.Value})
				}
				es = append(es, ex)
			}
		}
		collector.addTyped(ls, series, es, aux)
	}
	return nil
}
