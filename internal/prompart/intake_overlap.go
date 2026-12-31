package prompart

import (
	"slices"

	"github.com/go-graphite/go-carbon/points"
)

// PreferIntakeSample shares the read-side overlap order. In-order conflicts
// are still handled by remote-write admission.
func PreferIntakeSample(candidate, current sample) bool {
	return preferHistoricalSample(candidate, current)
}

func compactIntakePoints(data []points.Point) []points.Point {
	for i := 1; i < len(data); i++ {
		if data[i-1].Timestamp != data[i].Timestamp {
			continue
		}
		out := slices.Clone(data[:i])
		for _, point := range data[i:] {
			last := &out[len(out)-1]
			if point.Timestamp != last.Timestamp {
				out = append(out, point)
			} else if point.Value > last.Value {
				*last = point
			}
		}
		return out
	}
	return data
}

func compactIntakeTyped(data []sample) []sample {
	out := data[:0]
	for _, point := range data {
		if len(out) == 0 || point.Timestamp != out[len(out)-1].Timestamp {
			out = append(out, point)
		} else if PreferIntakeSample(point, out[len(out)-1]) {
			out[len(out)-1] = point
		}
	}
	return out
}
