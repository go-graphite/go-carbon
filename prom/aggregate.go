package prom

import (
	"context"
	"errors"
	"math"
	"math/bits"
	"slices"

	"github.com/go-graphite/go-carbon/points"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/util/kahansum"
)

// AggregateOp identifies an aggregation the caller can evaluate near storage.
type AggregateOp uint64

const (
	AggregateNone AggregateOp = iota
	AggregateSum
	AggregateCount
	AggregateMin
	AggregateMax
)

// AggregateRequest describes an inclusive evaluation grid in milliseconds.
// A zero step represents an instant. MQEOrder selects the order used by
// the compatible query engine, including its instant metadata ordering.
type AggregateRequest struct {
	Op         AggregateOp
	Grouping   []string
	Without    bool
	Start, End int64
	Step       int64
	Lookback   int64
	MQEOrder   bool
}

// AggregateResult counts the original rows and samples replaced by the result.
type AggregateResult struct {
	Series, Samples int64
}

// ErrAggregateDecline indicates that the caller should use the original rows.
var ErrAggregateDecline = errors.New("prom: aggregate pushdown declined")

const maxAggregateCells = 4 << 20

type aggregateCell struct {
	value, correction float64
	lastSource        uint32
	occupied          bool
}

// Retain a bounded set of dense, pointer-free grids across standalone and
// grouped range reads. Empty and very large grids remain GC-owned.
const (
	minAggregateCellClass = 7
	maxAggregateCellClass = 11
	aggregateCellSlots    = 64 // Under 12 MiB across all classes.
)

var aggregateCellBuffers = func() [maxAggregateCellClass - minAggregateCellClass + 1]chan []aggregateCell {
	var classes [maxAggregateCellClass - minAggregateCellClass + 1]chan []aggregateCell
	for i := range classes {
		classes[i] = make(chan []aggregateCell, aggregateCellSlots)
	}
	return classes
}()

func aggregateCellBuffer(n int) chan []aggregateCell {
	class := bits.Len(uint(n)) - 1
	if class < minAggregateCellClass || class > maxAggregateCellClass {
		return nil
	}
	return aggregateCellBuffers[class-minAggregateCellClass]
}

func newAggregateCells(n int) []aggregateCell {
	select {
	case cells := <-aggregateCellBuffer(n):
		if cap(cells) >= n {
			cells = cells[:n]
			clear(cells)
			return cells
		}
	default:
	}
	return make([]aggregateCell, n)
}

type aggregateGroup struct {
	labels                          labels.Labels
	cells                           []aggregateCell
	constant                        [3]constantRangeSpan
	last, firstSampled, lastSampled int
}

// Aggregator consumes the same label-ordered rows as an ordinary Select.
// Per-step results depend on contributor order, including for equal extrema.
type Aggregator struct {
	req     AggregateRequest
	steps   int
	groups  []*aggregateGroup
	byKey   map[string]*aggregateGroup
	key     []byte
	builder labels.ScratchBuilder
	counts  AggregateResult
	cells   int
	work    int
}

func NewAggregator(req AggregateRequest) (*Aggregator, error) {
	switch req.Op {
	case AggregateSum, AggregateCount, AggregateMin, AggregateMax:
	default:
		return nil, ErrAggregateDecline
	}
	if req.End < req.Start || req.Step < 0 || req.Step == 0 && req.End != req.Start ||
		req.Lookback <= 0 || req.Start < math.MinInt64+req.Lookback ||
		!req.Without && slices.Contains(req.Grouping, labels.MetricName) {
		return nil, ErrAggregateDecline
	}
	if len(req.Grouping) > 256 {
		return nil, ErrAggregateDecline
	}
	steps := uint64(1)
	if req.Step > 0 {
		span := uint64(req.End) - uint64(req.Start)
		if span > math.MaxInt64 {
			return nil, ErrAggregateDecline
		}
		steps += span / uint64(req.Step)
	}
	if steps > maxRangeSteps {
		return nil, ErrAggregateDecline
	}
	req.Grouping = slices.Clone(req.Grouping)
	if req.Without {
		req.Grouping = append(req.Grouping, labels.MetricName)
	}
	slices.Sort(req.Grouping)
	req.Grouping = slices.Compact(req.Grouping)
	return &Aggregator{req: req, steps: int(steps), byKey: make(map[string]*aggregateGroup)}, nil
}

func (a *Aggregator) group(ls labels.Labels) (*aggregateGroup, error) {
	if a.req.Without {
		a.key = ls.BytesWithoutLabels(a.key, a.req.Grouping...)
	} else {
		a.key = ls.BytesWithLabels(a.key, a.req.Grouping...)
	}
	if group := a.byKey[string(a.key)]; group != nil {
		return group, nil
	}
	if len(a.groups) == maxAggregateCells {
		return nil, ErrAggregateDecline
	}
	if len(a.groups) == 0 {
		size := ls.Len()
		if !a.req.Without {
			size = min(size, len(a.req.Grouping))
		}
		a.builder = labels.NewScratchBuilder(size)
	}
	a.builder.Reset()
	ls.Range(func(l labels.Label) {
		if l.Name != labels.MetricName && l.Value != "" && slices.Contains(a.req.Grouping, l.Name) != a.req.Without {
			a.builder.Add(l.Name, l.Value)
		}
	})
	group := &aggregateGroup{labels: a.builder.Labels()}
	a.groups = append(a.groups, group)
	a.byKey[string(a.key)] = group
	return group, nil
}

// Add consumes an ordered Select row. The next call may reuse its samples.
// Leave histogram and start-timestamp semantics to the query evaluator.
func (a *Aggregator) Add(ctx context.Context, ls labels.Labels, samples []SelectSample) error {
	if err := a.chargeRow(ctx, len(samples)); err != nil {
		return err
	}
	for i, sample := range samples {
		if sample.Histogram != nil || sample.StartTimestamp != 0 ||
			i > 0 && sample.Timestamp <= samples[i-1].Timestamp {
			return ErrAggregateDecline
		}
	}
	return a.addOrdered(ctx, ls, samples, nil)
}

// AddFloatRun consumes a borrowed, clipped run of strictly ordered floats.
func (a *Aggregator) AddFloatRun(ctx context.Context, ls labels.Labels, run []points.Point) error {
	if err := a.chargeRow(ctx, len(run)); err != nil {
		return err
	}
	return a.addOrdered(ctx, ls, nil, run)
}

func (a *Aggregator) chargeRow(ctx context.Context, n int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if a.steps+n > maxRangeWork-a.work {
		return ErrAggregateDecline
	}
	a.work += a.steps + n
	return nil
}

func (a *Aggregator) addOrdered(ctx context.Context, ls labels.Labels, samples []SelectSample, run []points.Point) error {
	group, err := a.group(ls)
	if err != nil {
		return err
	}
	a.counts.Series++
	a.counts.Samples += int64(len(samples) + len(run))
	group.last = int(a.counts.Series)
	i := 0
	for step := range a.steps {
		if step%4096 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		ts := a.req.Start + int64(step)*a.req.Step
		var timestamp int64
		var v float64
		if run != nil {
			for i < len(run) && run[i].Timestamp <= ts {
				i++
			}
			if i != 0 {
				timestamp, v = run[i-1].Timestamp, run[i-1].Value
			}
		} else {
			for i < len(samples) && samples[i].Timestamp <= ts {
				i++
			}
			if i != 0 {
				timestamp, v = samples[i-1].Timestamp, samples[i-1].Value
			}
		}
		if i == 0 || timestamp <= ts-a.req.Lookback || value.IsStaleNaN(v) {
			continue
		}
		if group.cells == nil {
			if a.steps > maxAggregateCells-a.cells {
				return ErrAggregateDecline
			}
			a.cells += a.steps
			group.cells = newAggregateCells(a.steps)
		}
		if group.firstSampled == 0 {
			group.firstSampled = group.last
		}
		a.accumulate(&group.cells[step], v)
		group.lastSampled = group.last
	}
	return nil
}

func (a *Aggregator) accumulate(cell *aggregateCell, f float64) {
	if !cell.occupied {
		if a.req.Op == AggregateCount {
			f = 1
		}
		*cell = aggregateCell{value: f, occupied: true}
		return
	}
	switch a.req.Op {
	case AggregateSum:
		cell.value, cell.correction = kahansum.Inc(f, cell.value, cell.correction)
	case AggregateCount:
		cell.value++
	case AggregateMin:
		if cell.value > f || math.IsNaN(cell.value) {
			cell.value = f
		}
	case AggregateMax:
		if cell.value < f || math.IsNaN(cell.value) {
			cell.value = f
		}
	}
}

// Release returns dense grid scratch after the caller has finished with the
// aggregator. Results own their samples and may outlive this call.
func (a *Aggregator) Release() {
	for _, group := range a.groups {
		cells := group.cells
		group.cells = nil
		select {
		case aggregateCellBuffer(cap(cells)) <- cells:
		default:
		}
	}
}

// Result returns the group rows in evaluation order and the full source counts.
// A stale marker terminates an occupied run before the first missing step.
func (a *Aggregator) Result(ctx context.Context) ([]SelectSeries, AggregateResult, error) {
	slices.SortStableFunc(a.groups, func(x, y *aggregateGroup) int {
		switch {
		case !a.req.MQEOrder:
			return x.firstSampled - y.firstSampled
		case a.req.Start == a.req.End:
			return x.last - y.last
		default:
			return x.lastSampled - y.lastSampled
		}
	})
	out := make([]SelectSeries, 0, len(a.groups))
	for _, group := range a.groups {
		if err := ctx.Err(); err != nil {
			return nil, AggregateResult{}, err
		}
		var samples []SelectSample
		present := false
		for step, cell := range group.cells {
			ts := a.req.Start + int64(step)*a.req.Step
			if !cell.occupied {
				if present {
					samples = append(samples, SelectSample{Timestamp: ts, Value: math.Float64frombits(value.StaleNaN)})
				}
				present = false
				continue
			}
			f := cell.value
			if a.req.Op == AggregateSum {
				f += cell.correction
			}
			samples = append(samples, SelectSample{Timestamp: ts, Value: f})
			present = true
		}
		out = append(out, SelectSeries{Labels: group.labels, Samples: samples})
	}
	return out, a.counts, ctx.Err()
}
