package v2daemon

import (
	"cmp"
	"fmt"
	"math"
	"slices"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/value"
)

func (p *PrometheusStore) admitTyped(
	tenant string, series prom.WriteSeries, key []byte, latest points.Point, found bool, minimum, cutoff int64,
	accepted map[string][]points.Point,
) (prom.WriteSeries, int64, error, error) {
	out := prom.WriteSeries{Name: series.Name}
	head, hadHead := latest, found
	lastHistogram := p.latest.histograms[string(key)]
	data := appendCreatedTyped(series.Samples, series.Created, minimum, latestTime(latest, found))
	out.Samples = data[:0]
	var rejected error
	first := len(accepted[series.Name])
	times := accepted[series.Name]
	for _, s := range data {
		h := s.Histogram
		if h != nil {
			if err := validateHistogram(h); err != nil {
				if rejected == nil {
					rejected = promWriteError(tenant, series.Name, s.Timestamp, err.Error(), "sample-invalid-native-histogram")
				}
				continue
			}
		}
		switch {
		case found && s.Timestamp == latest.Timestamp && s.Timestamp >= minimum:
			if rejected == nil && !sameTypedSample(s, latest, lastHistogram) {
				rejected = promWriteError(tenant, series.Name, s.Timestamp,
					fmt.Sprintf("duplicate sample for timestamp %d; overrides not allowed", s.Timestamp),
					"sample-duplicate-timestamp")
			}
			continue
		case (s.Timestamp < minimum || found && s.Timestamp < latest.Timestamp) &&
			(p.window == 0 || s.Timestamp < cutoff):
			if rejected == nil {
				rejected = promOutOfOrderError(tenant, series.Name, s.Timestamp, minimum, p.window)
			}
			continue
		case s.Timestamp >= minimum && (!found || s.Timestamp > latest.Timestamp):
			latest, lastHistogram, found = points.Point{Timestamp: s.Timestamp, Value: s.Value}, h, true
		default:
			if p.window == 0 || s.Timestamp < cutoff || found && s.Timestamp == latest.Timestamp ||
				p.archive.policy == nil && promHasTimestamp(times, s.Timestamp) {
				continue
			}
			keep, err := p.keepPrometheusLateSample(tenant, series.Name, s)
			if err != nil {
				return out, 0, rejected, err
			}
			if !keep {
				continue
			}
			if !found || s.Timestamp > latest.Timestamp {
				latest, lastHistogram, found = points.Point{Timestamp: s.Timestamp, Value: s.Value}, h, true
			}
		}
		out.Samples = append(out.Samples, s)
		times = append(times, points.Point{Timestamp: s.Timestamp})
	}
	if len(times) != first {
		slices.SortFunc(out.Samples, func(a, b prom.SelectSample) int { return cmp.Compare(a.Timestamp, b.Timestamp) })
		accepted[series.Name] = times
		if !hadHead || latest.Timestamp > head.Timestamp {
			p.latest.advanceTyped(key, latest, lastHistogram)
		}
	}
	return out, latest.Timestamp, rejected, nil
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
