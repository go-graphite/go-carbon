package prom

import "math"

// ReadWindows is the union of (evaluation-width, evaluation] intervals, clipped
// to the engine's fetch bounds. It represents even a dense grid in constant space.
type ReadWindows struct {
	start, end, step, width int64
	from, until             int64
}

const (
	SelectLatest = 1
	SelectWindow = 2
)

// ReadWindows returns the sample windows applicable to a selector. EvalStart
// and EvalEnd are in selector time, with offsets already applied by the caller.
func (r SelectRequest) ReadWindows() (ReadWindows, bool) {
	width := r.Lookback
	switch r.Mode {
	case SelectLatest:
		if r.Range != 0 {
			return ReadWindows{}, false
		}
	case SelectWindow:
		width = r.Range
		if !windowFunction(r.Func) {
			return ReadWindows{}, false
		}
	default:
		return ReadWindows{}, false
	}
	if width <= 0 || r.Step < 0 || r.End < r.Start || r.EvalEnd < r.EvalStart || r.EvalStart < r.Start || r.EvalEnd > r.End || r.Step == 0 && r.EvalStart != r.EvalEnd || uint64(r.EvalEnd)-uint64(r.EvalStart) > math.MaxInt64 {
		return ReadWindows{}, false
	}
	end := r.EvalEnd
	if r.Step > 0 {
		end = r.EvalStart + (end-r.EvalStart)/r.Step*r.Step
	}
	return ReadWindows{r.EvalStart, end, r.Step, width, r.Start, r.End}, true
}

func windowFunction(fn string) bool {
	switch fn {
	case "", "rate", "increase", "irate", "delta", "idelta", "deriv", "predict_linear", "changes", "resets", "holt_winters", "double_exponential_smoothing", "avg_over_time", "sum_over_time", "count_over_time", "min_over_time", "max_over_time", "last_over_time", "present_over_time", "absent_over_time", "stddev_over_time", "stdvar_over_time", "quantile_over_time", "mad_over_time", "ts_of_min_over_time", "ts_of_max_over_time", "ts_of_last_over_time", "first_over_time", "ts_of_first_over_time":
		return true
	}
	return false
}

// Next returns the first closed interval intersecting [from, until]. Keeping
// the left boundary exclusive matches the engine's millisecond fetch bounds.
func (w ReadWindows) Next(from, until int64) (int64, int64, bool) {
	from, until = max(from, w.from), min(until, w.until, w.end)
	if w.width == 0 || from > until {
		return 0, 0, false
	}
	eval := w.start
	if from > eval {
		if w.step == 0 || from > w.end {
			return 0, 0, false
		}
		d := uint64(from) - uint64(eval)
		n := (d-1)/uint64(w.step) + 1
		if n > uint64(w.end-eval)/uint64(w.step) {
			return 0, 0, false
		}
		eval += int64(n) * w.step
	}
	left := int64(math.MinInt64)
	if eval >= math.MinInt64+w.width-1 {
		left = eval - (w.width - 1)
	}
	if left > until {
		return 0, 0, false
	}
	right := eval
	if w.step > 0 && w.step <= w.width {
		right = w.end
	}
	return max(from, left), min(until, right), true
}

func (w ReadWindows) Overlaps(from, until int64) bool {
	_, _, ok := w.Next(from, until)
	return ok
}

// Covers reports whether the whole closed interval is needed by the selector.
func (w ReadWindows) Covers(from, until int64) bool {
	first, last, ok := w.Next(from, until)
	return ok && first == from && last == until
}
