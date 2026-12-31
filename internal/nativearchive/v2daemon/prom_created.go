package v2daemon

import (
	"math"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/histogram"
)

// Resolve legacy RW2 creation timestamps while admission owns the series
// head. An already observed start, or a start behind the head, is ignored.
func appendCreatedFloat(data []points.Point, start, minimum, latest int64) []points.Point {
	if start <= 0 || start < minimum || start <= latest {
		return data
	}
	for i, p := range data {
		if start < p.Timestamp {
			return insertCreated(data, i, points.Point{Timestamp: start})
		}
		latest = max(latest, p.Timestamp)
		if start <= latest {
			break
		}
	}
	return data
}

func appendCreatedTyped(data []prom.SelectSample, start, minimum, latest int64) []prom.SelectSample {
	if start <= 0 || start < minimum || start <= latest {
		return data
	}
	for i, s := range data {
		if start < s.Timestamp {
			zero := prom.SelectSample{Timestamp: start}
			if h := s.Histogram; h != nil {
				zero.Histogram = &histogramwire.Histogram{Timestamp: start}
				if h.Int != nil {
					zero.Histogram.Int = &histogram.Histogram{
						Schema: h.Int.Schema, ZeroThreshold: h.Int.ZeroThreshold, CustomValues: h.Int.CustomValues,
					}
				} else {
					zero.Histogram.Float = &histogram.FloatHistogram{
						Schema: h.Float.Schema, ZeroThreshold: h.Float.ZeroThreshold, CustomValues: h.Float.CustomValues,
					}
				}
			}
			return insertCreated(data, i, zero)
		}
		latest = max(latest, s.Timestamp)
		if start <= latest {
			break
		}
	}
	return data
}

func insertCreated[T any](data []T, i int, zero T) []T {
	data = append(data, zero)
	copy(data[i+1:], data[i:len(data)-1])
	data[i] = zero
	return data
}

func latestTime(p points.Point, found bool) int64 {
	if !found {
		return math.MinInt64
	}
	return p.Timestamp
}
