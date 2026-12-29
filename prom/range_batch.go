package prom

import (
	"cmp"
	"context"
	"encoding/binary"
	"iter"
	"math"
	"slices"
	"unicode/utf8"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
)

// RangeResult describes the raw series and samples replaced by a range result.
// Callers use the source counts for fetch accounting. On the wire, the
// signature binds these counts and the decoded rows to the request.
type RangeResult struct {
	Series, Samples int64
	Signature       string
	RateInfoNames   []string // Sorted distinct names with at least one evaluated float point.
}

// CanPushSelectRange reports whether the function and grid are eligible.
// An eligible request can still decline based on its samples.
func CanPushSelectRange(req SelectRequest) bool {
	w, ok := rangeWindows(req)
	return ok && (req.Aggregate.Op == AggregateNone || canGroupRange(req.Aggregate, w))
}

func canGroupRange(spec AggregateRequest, w ReadWindows) bool {
	switch spec.Op {
	case AggregateSum, AggregateCount, AggregateMin, AggregateMax:
	default:
		return false
	}
	return len(spec.Grouping) <= 256 && (spec.Without || !slices.Contains(spec.Grouping, labels.MetricName)) &&
		spec.Start == w.start && spec.End == w.end && spec.Step == w.step
}

// EvaluateSelectRange evaluates a bounded batch of ordered raw rows. A nil
// result with a nil error asks the caller to use the original rows for PromQL.
// Empty evaluated series keep their labels for the caller's metadata phase.
func EvaluateSelectRange(ctx context.Context, req SelectRequest, raw []SelectSeries) ([]SelectSeries, *RangeResult, error) {
	return evaluateSelectRange(ctx, req, len(raw), false, false, rangeBatchRows(raw))
}

// EvaluateSelectRangeInProcess is the unsigned form of EvaluateSelectRange.
// Long, constant grouped rows can use XORChunks instead of decoded samples.
func EvaluateSelectRangeInProcess(ctx context.Context, req SelectRequest, raw []SelectSeries) ([]SelectSeries, *RangeResult, error) {
	return evaluateSelectRange(ctx, req, len(raw), true, false, rangeBatchRows(raw))
}

// EvaluateSelectRangeRowsInProcess consumes the same ordered rows as the batch
// evaluator. Each row's samples are borrowed until the next iteration.
func EvaluateSelectRangeRowsInProcess(ctx context.Context, req SelectRequest, raw iter.Seq2[SelectSeries, error]) ([]SelectSeries, *RangeResult, error) {
	return evaluateSelectRange(ctx, req, 0, true, false, raw)
}

// EvaluateSelectGroupedCounterRowsInProcess applies the work budget to each
// streamed series. The caller must enforce source limits and a query deadline.
// The ordinary batch and other streaming offers retain their query-wide budget.
func EvaluateSelectGroupedCounterRowsInProcess(ctx context.Context, req SelectRequest, raw iter.Seq2[SelectSeries, error]) ([]SelectSeries, *RangeResult, error) {
	if req.Aggregate.Op != AggregateSum || !isRangeCounter(req.Func) {
		return nil, nil, nil
	}
	return evaluateSelectRange(ctx, req, 0, true, true, raw)
}

func rangeBatchRows(raw []SelectSeries) iter.Seq2[SelectSeries, error] {
	return func(yield func(SelectSeries, error) bool) {
		for _, row := range raw {
			if !yield(row, nil) {
				return
			}
		}
	}
}

func evaluateSelectRange(ctx context.Context, req SelectRequest, rowCount int, compact, perSeriesBudget bool, raw iter.Seq2[SelectSeries, error]) ([]SelectSeries, *RangeResult, error) {
	w, ok := rangeWindows(req)
	if !ok || rowCount > maxRangeCells {
		return nil, nil, nil
	}
	eval := rangeEvaluator{windows: w, fn: req.Func, simple: rangeFunction(req.Func), rateInfo: req.RangeRateInfo}
	var counts RangeResult
	var group *rangeGroups
	if spec := req.Aggregate; spec.Op != AggregateNone {
		if !canGroupRange(spec, w) {
			return nil, nil, nil
		}
		// Range results use exact step timestamps. The outer aggregate's
		// lookback has no bearing on whether a point is present at a step.
		spec.Lookback = 1
		agg, err := NewAggregator(spec)
		if err != nil {
			return nil, nil, nil
		}
		defer agg.Release()
		eval.compactExtrema = spec.Op == AggregateSum && agg.steps >= 64 &&
			(req.Func == "min_over_time" || req.Func == "max_over_time")
		eval.compactIncrease = compact && spec.Op == AggregateSum && agg.steps >= 64 && req.Func == "increase"
		group = &rangeGroups{
			agg:             agg,
			compact:         compact,
			compactIncrease: eval.compactIncrease,
			keepMetadata:    req.Func == "first_over_time" || req.Func == "last_over_time",
			builder:         labels.NewScratchBuilder(0),
			seenCapacity:    min(rowCount, 4096),
		}
	}

	var out []SelectSeries
	var scratch []SelectSample
	var cells, infoBytes int
	var infoNames map[string]struct{}
	var previous labels.Labels
	for row, err := range raw {
		if err != nil {
			return nil, nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if row.Packed != nil || len(row.XORChunks) != 0 || len(row.RangeOrder) != 0 || len(row.Samples) == 0 ||
			counts.Series == maxRangeCells || counts.Series != 0 && labels.Compare(previous, row.Labels) >= 0 {
			return nil, nil, nil
		}
		previous = row.Labels
		if perSeriesBudget {
			eval.work = 0
		}
		scratch, ok = eval.add(ctx, row.Labels, row.Samples, scratch[:0])
		if !ok {
			return nil, nil, ctx.Err()
		}
		if req.RangeRateInfo && (len(scratch) != 0 || eval.constant.start < eval.constant.end) {
			name := row.Labels.Get(labels.MetricName)
			if name == "" || !utf8.ValidString(name) {
				return nil, nil, nil
			}
			if _, seen := infoNames[name]; !seen && counterNeedsAnnotation(name) {
				infoBytes += rangeInfoNameSize(name)
				if infoBytes > maxRangeInfoBytes {
					return nil, nil, nil
				}
				if infoNames == nil {
					infoNames = make(map[string]struct{})
				}
				infoNames[name] = struct{}{}
				counts.RateInfoNames = append(counts.RateInfoNames, name)
			}
		}
		counts.Series++
		counts.Samples += int64(len(row.Samples))
		if group != nil {
			if !group.add(row.Labels, scratch, eval.constant, uint32(counts.Series)) {
				return nil, nil, nil
			}
			continue
		}
		// Frames with just labels also take space and are bounded here.
		cells += 1 + len(scratch)
		if cells > maxRangeCells {
			return nil, nil, nil
		}
		out = append(out, SelectSeries{Labels: row.Labels, Samples: slices.Clone(scratch)})
	}
	if group != nil {
		out, ok = group.result(ctx)
		if !ok {
			return nil, nil, ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	slices.Sort(counts.RateInfoNames)
	return out, &counts, nil
}

type rangeGroups struct {
	agg             *Aggregator
	seen            map[string]struct{}
	key             []byte
	builder         labels.ScratchBuilder
	filtered        labels.Labels
	keepMetadata    bool
	compact         bool
	compactIncrease bool
	seenCapacity    int
}

type constantRangeSpan struct {
	value      float64
	start, end uint32 // Grid steps in [start, end).
	source     uint32
}

// A zero increase does not change an occupied positive-zero sum. Extend
// compact storage over simple overlaps while preserving each point's last
// contributing row. More fragmented grids still use the dense evaluator.
func overlayZeroRange(prior [3]constantRangeSpan, span constantRangeSpan) ([3]constantRangeSpan, bool) {
	var next [5]constantRangeSpan
	n := 0
	for _, run := range prior {
		if run.source == 0 {
			break
		}
		if run.start < span.start {
			run.end = min(run.end, span.start)
			next[n] = run
			n++
		}
	}
	next[n] = span
	n++
	for _, run := range prior {
		if run.end > span.end {
			run.start = max(run.start, span.end)
			next[n] = run
			n++
		}
	}
	if n > len(prior) {
		return prior, false
	}
	copy(prior[:], next[:len(prior)])
	return prior, true
}

func (r *rangeGroups) add(ls labels.Labels, samples []SelectSample, span constantRangeSpan, ordinal uint32) bool {
	// Match the range function's output label identity before grouping. An
	// output collision has to reach the engine so it can produce its error.
	r.builder.Reset()
	ls.Range(func(l labels.Label) {
		metadata := l.Name == model.MetricNameLabel || l.Name == model.MetricTypeLabel || l.Name == model.MetricUnitLabel
		if l.Value != "" && (r.keepMetadata || !metadata) {
			r.builder.Add(l.Name, l.Value)
		}
	})
	// Neither grouping nor collision detection retains these temporary
	// labels. Both copy the keys they store, and the group owns its labels.
	r.builder.Overwrite(&r.filtered)
	constant := span.start < span.end
	if len(samples) != 0 || constant {
		r.key = r.filtered.Bytes(r.key)
		if r.seen == nil {
			r.seen = make(map[string]struct{}, r.seenCapacity)
		}
		if _, duplicate := r.seen[string(r.key)]; duplicate {
			return false
		}
		r.seen[string(r.key)] = struct{}{}
	}

	a := r.agg
	g, err := a.group(r.filtered)
	if err != nil {
		return false
	}
	g.last = int(ordinal)
	if len(samples) == 0 && !constant {
		return true
	}
	if g.cells == nil {
		if g.constant[0].source == 0 {
			// Charge the same dense budget even if the group stays compact.
			if a.steps > maxAggregateCells-a.cells {
				return false
			}
			a.cells += a.steps
			if constant {
				span.source = ordinal
				g.constant[0] = span
				return true
			}
		} else if r.compactIncrease && constant && math.Float64bits(span.value) == 0 &&
			math.Float64bits(g.constant[0].value) == 0 {
			span.source = ordinal
			if next, ok := overlayZeroRange(g.constant, span); ok {
				g.constant = next
				return true
			}
		}
		g.cells = newAggregateCells(a.steps)
		for _, prior := range g.constant {
			for i := prior.start; i < prior.end; i++ {
				g.cells[i] = aggregateCell{value: prior.value, lastSource: prior.source, occupied: true}
			}
		}
		g.constant = [3]constantRangeSpan{}
	}
	if constant {
		for i := span.start; i < span.end; i++ {
			cell := &g.cells[i]
			a.accumulate(cell, span.value)
			cell.lastSource = ordinal
		}
	}
	for _, sample := range samples {
		step := 0
		if a.req.Step != 0 {
			step = int((sample.Timestamp - a.req.Start) / a.req.Step)
		}
		cell := &g.cells[step]
		a.accumulate(cell, sample.Value)
		cell.lastSource = ordinal
	}
	return true
}

// result keeps the last raw row's group order, even for empty groups.
// Consecutive points with the same last contributor use one run. The caller
// can recover the sampled order after restricting the result to any subgrid.
func (r *rangeGroups) result(ctx context.Context) ([]SelectSeries, bool) {
	a := r.agg
	slices.SortFunc(a.groups, func(x, y *aggregateGroup) int { return cmp.Compare(x.last, y.last) })
	out := make([]SelectSeries, 0, len(a.groups))
	cells := 0
	for _, g := range a.groups {
		if ctx.Err() != nil {
			return nil, false
		}
		if first := g.constant[0]; first.source != 0 {
			points, runs := 0, 0
			contiguous := true
			end := first.start
			for _, run := range g.constant {
				if run.source == 0 {
					break
				}
				contiguous = contiguous && run.start == end
				end = run.end
				points += int(run.end - run.start)
				runs++
			}
			cells += 1 + points
			if cells > maxRangeCells {
				return nil, false
			}
			// Extra runs are possible only for positive-zero sums.
			f := first.value + 0.0
			row := SelectSeries{Labels: g.labels, RangeOrder: make([]uint32, 0, 2*runs)}
			for _, run := range g.constant[:runs] {
				row.RangeOrder = append(row.RangeOrder, run.source, run.end-run.start)
			}
			if r.compact && contiguous && compactRangeFits(row.Labels, points, runs) {
				start := a.req.Start + int64(first.start)*a.req.Step
				row.XORChunks = constantRangeXOR(start, a.req.Step, f, uint32(points))
			} else {
				row.Samples = make([]SelectSample, 0, points)
				for _, run := range g.constant[:runs] {
					for i := run.start; i < run.end; i++ {
						row.Samples = append(row.Samples, SelectSample{Timestamp: a.req.Start + int64(i)*a.req.Step, Value: f})
					}
				}
			}
			out = append(out, row)
			continue
		}
		var points, runs, first, last int
		var previous uint32
		zeroGrid := r.compactIncrease
		for i, cell := range g.cells {
			if !cell.occupied {
				continue
			}
			if points == 0 {
				first = i
			}
			last = i
			points++
			zeroGrid = zeroGrid && math.Float64bits(cell.value)|math.Float64bits(cell.correction) == 0
			if cell.lastSource != previous {
				runs++
				previous = cell.lastSource
			}
		}
		cells += 1 + points
		if cells > maxRangeCells {
			return nil, false
		}
		row := SelectSeries{Labels: g.labels}
		chunk := zeroGrid && last-first+1 == points && compactRangeFits(row.Labels, points, runs)
		if points != 0 {
			row.RangeOrder = make([]uint32, 0, 2*runs)
			if chunk {
				start := a.req.Start + int64(first)*a.req.Step
				row.XORChunks = constantRangeXOR(start, a.req.Step, 0, uint32(points))
			} else {
				row.Samples = make([]SelectSample, 0, points)
			}
		}
		for i, cell := range g.cells {
			if !cell.occupied {
				continue
			}
			if !chunk {
				f := cell.value
				if a.req.Op == AggregateSum {
					// Add the compensation even for a single contributor to
					// match the engine's treatment of signed zero. Keep the
					// sum's NaN payload when both terms are NaNs so the wire
					// bits do not depend on instruction operand order.
					if math.IsNaN(f) {
						f += 0.0
					} else {
						f += cell.correction
					}
				}
				row.Samples = append(row.Samples, SelectSample{Timestamp: a.req.Start + int64(i)*a.req.Step, Value: f})
			}
			n := len(row.RangeOrder)
			if n != 0 && row.RangeOrder[n-2] == cell.lastSource {
				row.RangeOrder[n-1]++
			} else {
				row.RangeOrder = append(row.RangeOrder, cell.lastSource, 1)
			}
		}
		out = append(out, row)
	}
	return out, true
}

// Check a conservative upper bound on the ordinary float frame so that a
// compact row cannot bypass the legacy frame limit. Near the limit the caller
// sends decoded samples through the ordinary size check.
func compactRangeFits(ls labels.Labels, points, runs int) bool {
	if points < 64 {
		return false
	}
	// Frame headers, contributor runs, and float columns.
	size := uint64(64) + 10*uint64(runs-1) + 18*uint64(points)
	ls.Range(func(l labels.Label) { size += 33 + uint64(len(l.Name)) + uint64(len(l.Value)) })
	return size <= MaxSelectFrame
}

// After the first timestamp, value and time delta, a constant XOR grid uses
// one zero bit for the second value and two zero bits per remaining point.
func constantRangeXOR(start, step int64, value float64, count uint32) []byte {
	var header [2 + 2*binary.MaxVarintLen64 + 8]byte
	binary.BigEndian.PutUint16(header[:], uint16(count))
	prefix := binary.AppendVarint(header[:2], start)
	prefix = binary.BigEndian.AppendUint64(prefix, math.Float64bits(value))
	prefix = binary.AppendUvarint(prefix, uint64(step))
	zeroBytes := int((2*(count-2) + 1 + 7) / 8)
	size := len(prefix) + zeroBytes
	frame := binary.AppendUvarint(make([]byte, 0, size+binary.MaxVarintLen64), uint64(size))
	frame = append(frame, prefix...)
	return frame[:len(frame)+zeroBytes]
}

// RangeOrder is valid only on grouped range responses. Its run lengths
// must cover exactly the decoded points and refer to existing input rows.
func validRangeOrder(order []uint32, grouped bool, points int, sources int64) bool {
	if !grouped {
		return len(order) == 0
	}
	if len(order)%2 != 0 {
		return false
	}
	for i := 0; i < len(order); i += 2 {
		source, count := order[i], order[i+1]
		if source == 0 || int64(source) > sources || count == 0 || uint64(count) > uint64(points) ||
			i > 0 && source == order[i-2] {
			return false
		}
		points -= int(count)
	}
	return points == 0
}
