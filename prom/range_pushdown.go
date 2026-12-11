package prom

import (
	"context"
	"math"

	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/util/kahansum"
)

const (
	maxRangeSteps = 11001
	maxRangeCells = 4 << 20
	maxRangeWork  = 16 << 20
)

// rangeEvaluator walks two cursors over one row. The same checked grid is
// used for every row in the batch.
type rangeEvaluator struct {
	windows ReadWindows
	eval    func([]SelectSample) float64
	points  []SelectSample
	work    int
}

func newRangeEvaluator(req SelectRequest) (rangeEvaluator, bool) {
	w, ok := req.ReadWindows()
	if !ok || req.Mode != SelectWindow || w.start < math.MinInt64+w.width ||
		w.step > 0 && (w.end-w.start)/w.step >= maxRangeSteps {
		return rangeEvaluator{}, false
	}
	fn := rangeFunction(req.Func)
	return rangeEvaluator{windows: w, eval: fn}, fn != nil
}

// add returns false if the caller needs to evaluate this row. PromQL matrix
// selectors discard stale markers while retaining ordinary NaN payloads.
func (e *rangeEvaluator) add(ctx context.Context, samples []SelectSample, dst []SelectSample) ([]SelectSample, bool) {
	if len(samples) > maxRangeWork-e.work {
		return dst, false
	}
	e.work += len(samples)
	e.points = e.points[:0]
	points := samples
	filtered := false
	for i, p := range samples {
		if i%4096 == 0 && ctx.Err() != nil {
			return dst, false
		}
		if p.Histogram != nil || p.StartTimestamp != 0 || i > 0 && p.Timestamp <= samples[i-1].Timestamp {
			return dst, false
		}
		if value.IsStaleNaN(p.Value) {
			if !filtered {
				e.points = append(e.points[:0], samples[:i]...)
				filtered = true
			}
		} else if filtered {
			e.points = append(e.points, p)
		}
	}
	if filtered {
		points = e.points
	}
	w := e.windows
	first, last := 0, 0
	for ts := w.start; len(points) != 0; ts += w.step {
		if ctx.Err() != nil {
			return dst, false
		}
		for last < len(points) && points[last].Timestamp <= ts {
			last++
		}
		for first < last && points[first].Timestamp <= ts-w.width {
			first++
		}
		if first < last {
			n := last - first
			if n > maxRangeWork-e.work {
				return dst, false
			}
			e.work += n
			dst = append(dst, SelectSample{Timestamp: ts, Value: e.eval(points[first:last])})
		}
		if first == len(points) || ts == w.end {
			break
		}
	}
	return dst, true
}

func rangeFunction(fn string) func([]SelectSample) float64 {
	switch fn {
	case "count_over_time":
		return func(p []SelectSample) float64 { return float64(len(p)) }
	case "present_over_time":
		return func([]SelectSample) float64 { return 1 }
	case "first_over_time":
		return func(p []SelectSample) float64 { return p[0].Value }
	case "last_over_time":
		return func(p []SelectSample) float64 { return p[len(p)-1].Value }
	case "min_over_time", "max_over_time":
		return func(p []SelectSample) float64 {
			best := p[0].Value
			for _, point := range p[1:] {
				v := point.Value
				if math.IsNaN(best) || fn == "min_over_time" && v < best || fn == "max_over_time" && v > best {
					best = v
				}
			}
			return best
		}
	case "sum_over_time":
		return func(p []SelectSample) float64 {
			var sum, compensation float64
			for _, point := range p {
				sum, compensation = kahansum.Inc(point.Value, sum, compensation)
			}
			if math.IsInf(sum, 0) {
				return sum
			}
			return sum + compensation
		}
	case "changes", "resets":
		return func(p []SelectSample) float64 {
			var count int
			for i, point := range p[1:] {
				prev, cur := p[i].Value, point.Value
				if fn == "resets" && cur < prev ||
					fn == "changes" && cur != prev && !(math.IsNaN(cur) && math.IsNaN(prev)) {
					count++
				}
			}
			return float64(count)
		}
	}
	return nil
}
