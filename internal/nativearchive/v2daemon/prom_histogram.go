package v2daemon

import (
	"cmp"
	"fmt"
	"math"
	"slices"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/value"
)

func (p *PrometheusStore) admitTyped(
	tenant string, series prom.WriteSeries, key []byte, previous promLatestPoint, found bool, minimum, cutoff int64,
	accepted *promAcceptedPoints, receipt promReceiptBatch, otlp bool, headAppend *promHeadAppend, admission *promHeadAdmission,
) (prom.WriteSeries, int64, int, error, error) {
	out := prom.WriteSeries{Name: series.Name}
	latest, hadHead := previous.Point, found
	lastHistogram := p.latest.histograms[string(key)]
	data := appendCreatedTyped(series.Samples, series.Created, minimum, latestTime(latest, found))
	out.Samples = data[:0]
	var rejected error
	duplicates := 0
	times := accepted.points[series.Name]
	first := len(times)
	var timestamps promTimestampProbe
	for _, s := range data {
		h := s.Histogram
		if h != nil {
			if err := validateHistogram(h); err != nil {
				admission.metrics.Reject(admission.route, prommetrics.InvalidHistogram, 1)
				if rejected == nil {
					rejected = promWriteError(tenant, series.Name, s.Timestamp, err.Error(), "sample-invalid-native-histogram")
				}
				continue
			}
		}
		switch {
		case found && s.Timestamp == latest.Timestamp && s.Timestamp >= minimum:
			same := sameTypedSample(s, latest, lastHistogram)
			if same {
				duplicates++
			} else {
				admission.metrics.Reject(admission.route, prommetrics.DuplicateTime, 1)
			}
			if rejected == nil && !same {
				rejected = promWriteError(tenant, series.Name, s.Timestamp,
					fmt.Sprintf("duplicate sample for timestamp %d; overrides not allowed", s.Timestamp),
					"sample-duplicate-timestamp")
			}
			continue
		case (s.Timestamp < minimum || found && s.Timestamp < latest.Timestamp) &&
			(p.window == 0 || s.Timestamp < cutoff):
			if rejected == nil {
				rejected = p.promOutOfOrderError(tenant, series.Name, s.Timestamp, minimum, otlp)
			}
			admission.metrics.Reject(admission.route, prommetrics.OutOfOrder, 1)
			headAppend.empty = p.window > 0
			continue
		case s.Timestamp >= minimum && (!found || s.Timestamp > latest.Timestamp):
			latest, lastHistogram, found = points.Point{Timestamp: s.Timestamp, Value: s.Value}, h, true
			headAppend.first = min(headAppend.first, s.Timestamp)
		default:
			if p.window == 0 || s.Timestamp < cutoff || found && s.Timestamp == latest.Timestamp {
				continue
			}
			if p.archive.policy == nil && (timestamps.containsOrdered(times[first:], s.Timestamp) ||
				accepted.contains(series.Name, s.Timestamp, previous.Timestamp, hadHead)) {
				continue
			}
			keep, err := p.keepPrometheusLateSample(tenant, series.Name, s)
			if err != nil {
				return out, 0, 0, rejected, err
			}
			if !keep {
				continue
			}
			out.Late.Append(s.Timestamp)
			if !found || s.Timestamp > latest.Timestamp {
				latest, lastHistogram, found = points.Point{Timestamp: s.Timestamp, Value: s.Value}, h, true
			}
		}
		out.Samples = append(out.Samples, s)
		times = append(times, points.Point{Timestamp: s.Timestamp})
	}
	if len(times) != first {
		slices.SortFunc(out.Samples, func(a, b prom.SelectSample) int { return cmp.Compare(a.Timestamp, b.Timestamp) })
		accepted.points[series.Name] = times
		if !hadHead || latest.Timestamp > previous.Timestamp {
			p.latest.advanceTyped(key, previous.advance(latest, receipt), lastHistogram)
		} else {
			p.latest.noteActivity(previous, receipt)
		}
	} else if duplicates > 0 {
		p.latest.noteActivity(previous, receipt)
	}
	return out, latest.Timestamp, len(out.Samples) + duplicates, rejected, nil
}

func validateHistogram(h *histogramwire.Histogram) error {
	switch {
	case h.Int != nil:
		if !value.IsStaleNaN(h.Int.Sum) {
			return h.Int.Validate()
		}
	case h.Float != nil:
		if !value.IsStaleNaN(h.Float.Sum) {
			return h.Float.Validate()
		}
	default:
		return fmt.Errorf("missing native histogram")
	}
	return nil
}

func sameTypedSample(sample prom.SelectSample, last points.Point, histogram *histogramwire.Histogram) bool {
	if sample.Histogram == nil || histogram == nil {
		return sample.Histogram == nil && histogram == nil &&
			math.Float64bits(sample.Value) == math.Float64bits(last.Value)
	}
	return sample.Histogram.Equal(*histogram)
}

func typedSampleBytes(s prom.SelectSample) int {
	const header = 128
	if s.Histogram == nil {
		return header
	}
	if h := s.Histogram.Int; h != nil {
		return header + 8*(len(h.PositiveSpans)+len(h.NegativeSpans)+len(h.PositiveBuckets)+len(h.NegativeBuckets)+len(h.CustomValues))
	}
	h := s.Histogram.Float
	return header + 8*(len(h.PositiveSpans)+len(h.NegativeSpans)+len(h.PositiveBuckets)+len(h.NegativeBuckets)+len(h.CustomValues))
}
