package prom

import (
	"context"
	"math"
	"math/bits"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/util/kahansum"
)

const (
	maxRangeSteps = 11001
	maxRangeCells = 4 << 20
	maxRangeWork  = 16 << 20
)

// rangeEvaluator reuses its float buffer and window state across ordered rows.
// Windows and result timestamps are in selector time, after offset and @.
type rangeEvaluator struct {
	windows         ReadWindows
	fn              string
	simple          func([]SelectSample) float64
	points          []SelectSample
	filtered        []SelectSample
	values          []float64
	work            int
	rateInfo        bool
	compactExtrema  bool
	compactIncrease bool
	constant        constantRangeSpan
}

func rangeWindows(req SelectRequest) (ReadWindows, bool) {
	w, ok := req.ReadWindows()
	if !ok || req.Mode != SelectWindow || req.LabelsOnly || req.Label != "" ||
		w.start < math.MinInt64+w.width || w.width > math.MaxInt64/int64(time.Millisecond) ||
		w.step > 0 && (w.end-w.start)/w.step >= maxRangeSteps {
		return ReadWindows{}, false
	}
	if req.RangeRateInfo && !isRangeCounter(req.Func) {
		return ReadWindows{}, false
	}
	if isRangeCounter(req.Func) {
		named := false
		for _, matcher := range req.Matchers {
			if matcher.Name != labels.MetricName {
				continue
			}
			named = named || (matcher.Type == "=" && matcher.Value != "" || matcher.Type == "=~")
			if !req.RangeRateInfo && matcher.Type == "=" && counterNeedsAnnotation(matcher.Value) {
				return ReadWindows{}, false
			}
		}
		if req.RangeRateInfo && !named {
			return ReadWindows{}, false
		}
	}
	return w, supportedRangeFunction(req.Func)
}

func isRangeCounter(fn string) bool { return fn == "rate" || fn == "increase" }

func supportedRangeFunction(fn string) bool {
	switch fn {
	case "rate", "increase", "irate", "delta", "idelta", "avg_over_time", "mad_over_time":
		return true
	default:
		return rangeFunction(fn) != nil
	}
}

func counterNeedsAnnotation(name string) bool {
	return name != "" && !strings.HasSuffix(name, "_total") && !strings.HasSuffix(name, "_sum") &&
		!strings.HasSuffix(name, "_count") && !strings.HasSuffix(name, "_bucket")
}

func (e *rangeEvaluator) charge(n int) bool {
	if n > maxRangeWork-e.work {
		return false
	}
	e.work += n
	return true
}

// add returns false if the caller needs to evaluate the original row. PromQL
// matrix selectors discard stale markers while retaining ordinary NaN payloads.
func (e *rangeEvaluator) add(ctx context.Context, ls labels.Labels, samples []SelectSample, dst []SelectSample) ([]SelectSample, bool) {
	e.constant = constantRangeSpan{}
	if !e.charge(len(samples)) {
		return dst, false
	}
	firstStale := len(samples)
	for i, p := range samples {
		if i%4096 == 0 && ctx.Err() != nil {
			return dst, false
		}
		if p.Histogram != nil || p.StartTimestamp != 0 || i > 0 && p.Timestamp <= samples[i-1].Timestamp {
			return dst, false
		}
		if value.IsStaleNaN(p.Value) {
			firstStale = min(firstStale, i)
		}
	}
	e.points = samples
	if firstStale != len(samples) {
		// Rows without stale markers can use the original samples. Only
		// copy when the evaluator needs to skip an interior sample.
		kept := e.filtered[:0]
		kept = append(kept, samples[:firstStale]...)
		for i, p := range samples[firstStale+1:] {
			if i%4096 == 0 && ctx.Err() != nil {
				return dst, false
			}
			if !value.IsStaleNaN(p.Value) {
				kept = append(kept, p)
			}
		}
		e.filtered, e.points = kept, kept
	}
	// The engine attaches a query-positioned annotation to these counter
	// names. Leave it to the caller, which has the original expression.
	if !e.rateInfo && len(e.points) >= 2 && isRangeCounter(e.fn) &&
		counterNeedsAnnotation(ls.Get(labels.MetricName)) {
		return dst, false
	}
	w := e.windows
	if len(e.points) == 0 {
		return dst, true
	}
	steps := w.steps()
	if !e.charge(steps) {
		return dst, false
	}
	if steps > 1 && w.step < w.width && (e.fn == "min_over_time" || e.fn == "max_over_time") {
		if e.compactExtrema {
			if span, ok := e.constantExtremaSpan(ctx); ok {
				e.constant = span
				return dst, true
			}
		}
		return e.extrema(ctx, dst, e.fn == "max_over_time")
	}
	first, last := 0, 0
	flatIncrease := e.fn == "increase" && e.flat()
	if flatIncrease && e.compactIncrease {
		span, work := e.constantIncreaseSpan(ctx)
		if span.start < span.end {
			if !e.charge(work) {
				return dst, false
			}
			e.constant = span
			return dst, true
		}
	}
	var flatValue float64
	flatReady := false
	for ts := w.start; ; ts += w.step {
		if ctx.Err() != nil {
			return dst, false
		}
		for last < len(e.points) && e.points[last].Timestamp <= ts {
			last++
		}
		for first < last && e.points[first].Timestamp <= ts-w.width {
			first++
		}
		if n := last - first; n != 0 {
			switch {
			case flatReady && n >= 2:
				dst = append(dst, SelectSample{Timestamp: ts, Value: flatValue})
			default:
				if !e.charge(n) {
					return dst, false
				}
				f, present, exact := e.evaluate(e.points[first:last], ts)
				if !exact {
					return dst, false
				}
				if present {
					dst = append(dst, SelectSample{Timestamp: ts, Value: f})
					if flatIncrease && n >= 2 {
						flatValue, flatReady = f, true
					}
				}
			}
		}
		if first == len(e.points) || ts == w.end {
			return dst, true
		}
	}
}

// Every point is visible for [T, T+width). Identical values and abutting
// intervals make the extrema constant throughout their union.
func (e *rangeEvaluator) constantExtremaSpan(ctx context.Context) (constantRangeSpan, bool) {
	points, w := e.points, e.windows
	f := points[0].Value
	if math.IsNaN(f) {
		return constantRangeSpan{}, false
	}
	valueBits := math.Float64bits(f)
	for i, point := range points[1:] {
		if math.Float64bits(point.Value) != valueBits ||
			uint64(point.Timestamp)-uint64(points[i].Timestamp) > uint64(w.width) ||
			i%4096 == 0 && ctx.Err() != nil {
			return constantRangeSpan{}, false
		}
	}
	span := w.constantSpan(points[0].Timestamp, points[len(points)-1].Timestamp)
	span.value = f
	return span, true
}

// constantIncreaseSpan is called after flat has proved that the counter is
// unchanged. A pair of points is visible from its newer timestamp until
// its older timestamp leaves the window. Consecutive pairs abut or overlap
// when each triple spans at most one window.
func (e *rangeEvaluator) constantIncreaseSpan(ctx context.Context) (constantRangeSpan, int) {
	points, w := e.points, e.windows
	if len(points) < 2 {
		return constantRangeSpan{}, 0
	}
	for i := 2; i < len(points); i++ {
		if uint64(points[i].Timestamp)-uint64(points[i-2].Timestamp) > uint64(w.width) ||
			i%4096 == 0 && ctx.Err() != nil {
			return constantRangeSpan{}, 0
		}
	}

	first, last := points[0].Timestamp, points[len(points)-1].Timestamp
	span := w.constantSpan(points[1].Timestamp, points[len(points)-2].Timestamp)
	if span.start == span.end {
		return span, 0
	}

	// Charge the same work as the flat per-step evaluator. It scans the
	// first multi-point window, reuses zero for later multi-point windows,
	// and visits each singleton before and after the covered span.
	firstEval := w.start + int64(span.start)*w.step
	start := sort.Search(len(points), func(i int) bool { return points[i].Timestamp > firstEval-w.width })
	end := sort.Search(len(points), func(i int) bool { return points[i].Timestamp > firstEval })
	leading := w.constantSpan(first, first)
	trailing := w.constantSpan(last, last)
	work := end - start
	if leading.start < min(leading.end, span.start) {
		work += int(min(leading.end, span.start) - leading.start)
	}
	if trailing.end > max(trailing.start, span.end) {
		work += int(trailing.end - max(trailing.start, span.end))
	}
	return span, work
}

// constantSpan projects [from, last+width) onto a multi-step evaluation grid.
func (w ReadWindows) constantSpan(from, last int64) constantRangeSpan {
	from = max(w.start, from)
	until := w.end
	if until-w.width >= last {
		until = last + (w.width - 1)
	}
	if from > until {
		return constantRangeSpan{}
	}
	offset := uint64(from - w.start)
	step := uint64(w.step)
	start := (offset + step - 1) / step
	end := uint64(until-w.start)/step + 1
	return constantRangeSpan{start: uint32(start), end: uint32(end)}
}

func (w ReadWindows) steps() int {
	if w.step == 0 {
		return 1
	}
	return 1 + int((w.end-w.start)/w.step)
}

func (e *rangeEvaluator) flat() bool {
	f := e.points[0].Value
	if math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
		return false
	}
	bits := math.Float64bits(f)
	for _, p := range e.points[1:] {
		if math.Float64bits(p.Value) != bits {
			return false
		}
	}
	return true
}

// extrema keeps the remaining candidates in best-first order as the
// window advances. Each point enters and leaves the queue at most once.
func (e *rangeEvaluator) extrema(ctx context.Context, dst []SelectSample, wantMax bool) ([]SelectSample, bool) {
	w := e.windows
	var small [32]int
	queue := small[:0]
	head, next := 0, 0
	for ts := w.start; ; ts += w.step {
		if ctx.Err() != nil {
			return dst, false
		}
		left := ts - w.width
		for head < len(queue) && e.points[queue[head]].Timestamp <= left {
			head++
		}
		if head == len(queue) {
			queue, head = queue[:0], 0
		}
		for ; next < len(e.points) && e.points[next].Timestamp <= ts; next++ {
			if e.points[next].Timestamp <= left {
				continue
			}
			f := e.points[next].Value
			for len(queue) > head {
				tail := e.points[queue[len(queue)-1]].Value
				// Numbers win over NaNs, all-NaN windows keep the last NaN,
				// and equal numbers keep the first value's bits.
				if !math.IsNaN(tail) && math.Float64bits(f) != math.Float64bits(tail) &&
					!(wantMax && f > tail || !wantMax && f < tail) {
					break
				}
				queue = queue[:len(queue)-1]
			}
			if len(queue) == cap(queue) && head >= len(queue)/2 {
				queue = queue[:copy(queue, queue[head:])]
				head = 0
			}
			queue = append(queue, next)
		}
		if head < len(queue) {
			dst = append(dst, SelectSample{Timestamp: ts, Value: e.points[queue[head]].Value})
		}
		if ts == w.end || next == len(e.points) && head == len(queue) {
			return dst, true
		}
	}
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
	case "ts_of_first_over_time":
		return func(p []SelectSample) float64 { return float64(p[0].Timestamp) / 1000 }
	case "ts_of_last_over_time":
		return func(p []SelectSample) float64 { return float64(max(0, p[len(p)-1].Timestamp)) / 1000 }
	case "ts_of_min_over_time", "ts_of_max_over_time":
		return func(p []SelectSample) float64 {
			best := p[0]
			for _, point := range p[1:] {
				v := point.Value
				if math.IsNaN(best.Value) || fn == "ts_of_min_over_time" && v <= best.Value ||
					fn == "ts_of_max_over_time" && v >= best.Value {
					best = point
				}
			}
			return float64(best.Timestamp) / 1000
		}
	case "stddev_over_time", "stdvar_over_time":
		return func(p []SelectSample) float64 {
			var mean, meanCorrection, squares, squaresCorrection float64
			for i, point := range p {
				delta := point.Value - (mean + meanCorrection)
				mean, meanCorrection = kahansum.Inc(delta/float64(i+1), mean, meanCorrection)
				squares, squaresCorrection = kahansum.Inc(delta*(point.Value-(mean+meanCorrection)), squares, squaresCorrection)
			}
			variance := (squares + squaresCorrection) / float64(len(p))
			if fn == "stddev_over_time" {
				return math.Sqrt(variance)
			}
			return variance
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

// evaluate covers the float-only operations used by pushed range selects.
// The engine handles exceptional values that need a different algorithm.
func (e *rangeEvaluator) evaluate(window []SelectSample, ts int64) (f float64, present, exact bool) {
	if e.simple != nil {
		return e.simple(window), true, true
	}
	switch e.fn {
	case "rate", "increase", "delta", "irate", "idelta":
		if len(window) < 2 {
			return 0, false, true
		}
		switch e.fn {
		case "rate", "increase", "delta":
			return extrapolatedFloatRange(window, ts, e.windows.width, e.fn != "delta", e.fn == "rate"), true, true
		default:
			a, b := window[len(window)-2], window[len(window)-1]
			if e.fn == "idelta" {
				return b.Value - a.Value, true, true
			}
			change := b.Value
			if !(b.Value < a.Value) { // NaN is a difference, not a reset.
				change -= a.Value
			}
			return change / (float64(b.Timestamp-a.Timestamp) / 1000), true, true
		}
	case "avg_over_time":
		sum, correction := window[0].Value, 0.0
		for _, point := range window[1:] {
			sum, correction = kahansum.Inc(point.Value, sum, correction)
			if math.IsInf(sum, 0) {
				// Leave the overflow-safe incremental mean to PromQL.
				return 0, false, false
			}
		}
		n := float64(len(window))
		return sum/n + correction/n, true, true
	case "mad_over_time":
		// The two median sorts also count against the work budget.
		perSample := 2 * bits.Len(uint(len(window)))
		if len(window) > (maxRangeWork-e.work)/perSample {
			return 0, false, false
		}
		e.work += len(window) * perSample
		e.values = e.values[:0]
		for _, point := range window {
			if math.IsNaN(point.Value) {
				return math.NaN(), true, true
			}
			if math.IsInf(point.Value, 0) {
				return 0, false, false
			}
			e.values = append(e.values, point.Value)
		}
		center := rangeMedian(e.values)
		for i, v := range e.values {
			e.values[i] = math.Abs(v - center)
			if math.IsInf(e.values[i], 0) {
				return 0, false, false
			}
		}
		return rangeMedian(e.values), true, true
	default:
		return 0, false, false
	}
}

// PromQL interpolates with both neighbors even for an integral rank.
func rangeMedian(values []float64) float64 {
	slices.Sort(values)
	lower := (len(values) - 1) / 2
	weight := float64((len(values)-1)%2) / 2
	return values[lower]*(1-weight) + values[min(lower+1, len(values)-1)]*weight
}

// extrapolatedFloatRange computes the unanchored, no-start-timestamp PromQL
// change. Preserve the order of the seconds conversions and extrapolation
// operations so the caller receives the same float bits.
func extrapolatedFloatRange(window []SelectSample, end, width int64, counter, perSecond bool) float64 {
	first, last := window[0], window[len(window)-1]
	change := last.Value - first.Value
	if counter {
		for i, point := range window[1:] {
			if before := window[i].Value; point.Value < before {
				change += before
			}
		}
	}
	span := float64(last.Timestamp-first.Timestamp) / 1000
	gap := span / float64(len(window)-1)
	before := float64(first.Timestamp-(end-width)) / 1000
	after := float64(end-last.Timestamp) / 1000
	if before >= gap*1.1 {
		before = gap / 2
	}
	if counter && change > 0 && first.Value >= 0 {
		zero := span * (first.Value / change)
		if zero < before {
			before = zero
		}
	}
	if after >= gap*1.1 {
		after = gap / 2
	}
	factor := (span + before + after) / span
	if perSecond {
		factor /= (time.Duration(width) * time.Millisecond).Seconds()
	}
	return change * factor
}
