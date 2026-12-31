package prometheus

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"
	"google.golang.org/protobuf/encoding/protowire"
)

const writeV2Proto = "io.prometheus.write.v2.Request"

var errEmptyWriteV2 = errors.New("empty remote write v2 request")

type writeCounts struct {
	samples, histograms, exemplars int
}

func (counts writeCounts) setHeaders(headers http.Header) {
	headers.Set("X-Prometheus-Remote-Write-Samples-Written", strconv.Itoa(counts.samples))
	headers.Set("X-Prometheus-Remote-Write-Histograms-Written", strconv.Itoa(counts.histograms))
	headers.Set("X-Prometheus-Remote-Write-Exemplars-Written", strconv.Itoa(counts.exemplars))
}

func decodeWriteV2(body []byte, collector *writeSeriesCollector, aux *publicprom.AuxiliaryBatch, exemplars bool) (writeCounts, error) {
	var counts writeCounts
	for data := body; len(data) != 0; {
		field, _, n := protowire.ConsumeField(data)
		if n < 0 {
			break // Let the message decoder report the malformed protobuf.
		}
		switch field {
		case 1:
			return counts, errors.New("proto: Remote Write 1.0 field Timeseries in non-Remote Write 1.0 message")
		case 3:
			return counts, errors.New("proto: Remote Write 1.0 field Metadata in non-Remote Write 1.0 message")
		}
		data = data[n:]
	}
	var req writev2.Request
	if err := req.Unmarshal(body); err != nil {
		return counts, err
	}
	if len(req.Timeseries) == 0 {
		return counts, errEmptyWriteV2
	}
	if len(req.Symbols) == 0 {
		req.Symbols = []string{""}
	} else if req.Symbols[0] != "" {
		return counts, errors.New("proto: Remote Write 2.0 symbols must start with empty string")
	}
	var builder, exemplarBuilder labels.ScratchBuilder
	var ls []prom.Label
	for _, ts := range req.Timeseries {
		decoded, err := writeV2Labels(ts, &builder, req.Symbols)
		if err != nil {
			return writeCounts{}, err
		}
		ls = ls[:0]
		decoded.Range(func(l labels.Label) { ls = append(ls, prom.Label{Name: l.Name, Value: l.Value}) })
		if ts.Metadata.Type != writev2.Metadata_METRIC_TYPE_UNSPECIFIED || ts.Metadata.HelpRef != 0 || ts.Metadata.UnitRef != 0 {
			if uint64(ts.Metadata.HelpRef) >= uint64(len(req.Symbols)) {
				return writeCounts{}, errors.New("proto: Remote Write 2.0 invalid help reference")
			}
			if uint64(ts.Metadata.UnitRef) >= uint64(len(req.Symbols)) {
				return writeCounts{}, errors.New("proto: Remote Write 2.0 invalid unit reference")
			}
			m, err := ts.ToMetadata(req.Symbols)
			if err != nil {
				return writeCounts{}, err
			}
			collector.appendMetadata(aux, publicprom.MetricMetadata{
				MetricFamilyName: decoded.Get(prom.NameLabel), Type: publicprom.MetadataTypeNumber(string(m.Type)), Help: m.Help, Unit: m.Unit,
			})
		}
		var es []publicprom.Exemplar
		if exemplars {
			for _, e := range ts.Exemplars {
				if len(e.LabelsRefs)%2 != 0 {
					return writeCounts{}, errors.New("proto: Remote Write 2.0 odd number of exemplar label references")
				}
				ex, err := e.ToExemplar(&exemplarBuilder, req.Symbols)
				if err != nil {
					return writeCounts{}, errors.New("proto: Remote Write 2.0 invalid exemplar label reference")
				}
				es = append(es, publicprom.Exemplar{
					Labels: auxiliaryLabels(ex.Labels), Value: ex.Value, Timestamp: ex.Ts,
				})
			}
		}
		// Field 6 was the series creation timestamp in Mimir 3.0.1's
		// RW2 schema. The current Prometheus schema reserves that field.
		start, err := seriesCreated(ts.XXX_unrecognized)
		if err != nil {
			return writeCounts{}, err
		}
		series := prom.WriteSeries{Created: start}
		if len(ts.Histograms) == 0 {
			series.Data = make([]points.Point, 0, len(ts.Samples))
			for _, sample := range ts.Samples {
				series.Data = append(series.Data, points.Point{Timestamp: sample.Timestamp, Value: writeV2SampleValue(sample.Value)})
			}
		} else {
			series.Samples = make([]prom.SelectSample, 0, len(ts.Samples)+len(ts.Histograms))
			for _, sample := range ts.Samples {
				series.Samples = append(series.Samples, prom.SelectSample{Timestamp: sample.Timestamp, Value: writeV2SampleValue(sample.Value)})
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
		counts.samples += len(ts.Samples)
		counts.histograms += len(ts.Histograms)
		counts.exemplars += len(es)
		collector.addTyped(ls, series, es, aux)
	}
	return counts, nil
}

func writeV2SampleValue(value float64) float64 {
	// Mimir 3.0.1's distributor omits either zero in the ingester protobuf.
	// Match its stored zero and retain every other bit pattern, including NaNs.
	if math.Float64bits(value) == 1<<63 {
		return 0
	}
	return value
}

func seriesCreated(data []byte) (int64, error) {
	var start int64
	for len(data) != 0 {
		field, typ, n := protowire.ConsumeField(data)
		if n < 0 {
			return 0, protowire.ParseError(n)
		}
		if field == 6 {
			if typ != protowire.VarintType {
				return 0, wrongWriteWireType(typ, "CreatedTimestamp")
			}
			_, _, tag := protowire.ConsumeTag(data)
			ts, _ := protowire.ConsumeVarint(data[tag:n])
			start = int64(ts)
		}
		data = data[n:]
	}
	return start, nil
}

func writeV2Labels(ts writev2.TimeSeries, b *labels.ScratchBuilder, symbols []string) (labels.Labels, error) {
	if len(ts.LabelsRefs)%2 != 0 {
		return labels.EmptyLabels(), errors.New("proto: Remote Write 2.0 odd number of label references")
	}
	decoded, err := ts.ToLabels(b, symbols)
	if err != nil {
		return labels.EmptyLabels(), errors.New("proto: Remote Write 2.0 invalid label reference")
	}
	return decoded, nil
}

func auxiliaryLabels(ls labels.Labels) []publicprom.Label {
	out := make([]publicprom.Label, 0, ls.Len())
	ls.Range(func(l labels.Label) {
		out = append(out, publicprom.Label{Name: l.Name, Value: l.Value})
	})
	return out
}

func writeVersion(contentType string) (bool, error) {
	base, parameters, ok := strings.Cut(contentType, ";")
	if base != "application/x-protobuf" || !ok {
		return false, nil
	}
	for parameter := range strings.SplitSeq(parameters, ";") {
		key, value, found := strings.Cut(parameter, "=")
		if !found || strings.Contains(value, "=") {
			return false, fmt.Errorf("as per https://www.rfc-editor.org/rfc/rfc9110#parameter expected parameters to be key-values, got %s in %s content-type", parameter, contentType)
		}
		if key != "proto" {
			continue
		}
		switch value {
		case "prometheus.WriteRequest":
			return false, nil
		case writeV2Proto:
			return true, nil
		default:
			return false, fmt.Errorf("got %s content type; expected prometheus.WriteRequest or io.prometheus.write.v2.Request", contentType)
		}
	}
	return false, nil
}
