package prompart

import (
	"unsafe"

	"bytes"
	"cmp"
	"container/heap"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"sort"
	"strconv"

	"github.com/go-graphite/go-carbon/internal/prom/selectmem"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/util/annotations"
)

// ImportedPart pins a local part to the descriptor digest from its import receipt.
type ImportedPart struct {
	Dir    string
	Digest v2part.Digest
}

// RawSeries carries one offline selector result.
type RawSeries struct {
	Labels  labels.Labels `json:"labels"`
	Samples []RawSample   `json:"samples"`
}

// RawSample preserves scalar bits or the typed histogram wire payload.
type RawSample struct {
	Timestamp      int64  `json:"timestamp"`
	StartTimestamp int64  `json:"startTimestamp,omitempty"`
	FloatBits      string `json:"floatBits,omitempty"`
	Histogram      []byte `json:"histogram,omitempty"`
}

// SelectImported scans pinned source parts for an inclusive time window.
// Complete file verification precedes returning any samples.
func SelectImported(ctx context.Context, parts []ImportedPart, tenant string, start, end int64, matchers ...*labels.Matcher) ([]RawSeries, error) {
	if err := validateSelect(tenant, start, end, matchers); err != nil {
		return nil, err
	}
	if len(parts) == 0 {
		return nil, errors.New("select requires parts")
	}
	type block struct {
		desc partDescriptor
		rows *importedSeriesSet
	}
	sources := make([]block, 0, len(parts))
	seen := make(map[v2part.PartID]bool, len(parts))
	for _, ref := range parts {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		root, err := os.OpenRoot(ref.Dir)
		if err != nil {
			return nil, fmt.Errorf("select part %q: %w", ref.Dir, err)
		}
		desc, rows, err := selectPart(ctx, root, ref.Digest, tenant, start, end, matchers, &sourceRowOrder{})
		err = errors.Join(err, root.Close())
		if err != nil {
			return nil, fmt.Errorf("select part %q: %w", ref.Dir, err)
		}
		if seen[desc.Source.Incarnation] {
			return nil, errors.New("duplicate source block")
		}
		seen[desc.Source.Incarnation] = true
		if desc.SourceBounds.MinTime <= end && desc.SourceBounds.MaxTime > start {
			sources = append(sources, block{desc, &importedSeriesSet{remaining: rows}})
		}
	}
	slices.SortFunc(sources, func(a, b block) int {
		return cmp.Or(cmp.Compare(a.desc.SourceBounds.MinTime, b.desc.SourceBounds.MinTime),
			bytes.Compare(a.desc.Source.Incarnation[:], b.desc.Source.Incarnation[:]))
	})
	sets := make([]storage.SeriesSet, 0, len(sources))
	for _, block := range sources {
		sets = append(sets, block.rows)
	}
	return mergeImportedSeries(ctx, sets)
}

func validateSelect(tenant string, start, end int64, matchers []*labels.Matcher) error {
	if err := validateSourceTenant(tenant); err != nil {
		return err
	}
	if start > end {
		return errors.New("select requires a valid time window")
	}
	for _, m := range matchers {
		if m == nil {
			return errors.New("nil matcher")
		}
	}
	return nil
}

type sourceRowOrder struct {
	previous labels.Labels
	seen     bool
}

func selectPart(ctx context.Context, root *os.Root, digest v2part.Digest, tenant string, start, end int64, matchers []*labels.Matcher, order *sourceRowOrder) (
	desc partDescriptor, rows []storage.Series, err error,
) {
	p, err := openPart(root, digest)
	if err != nil {
		return desc, nil, err
	}
	defer func() { err = errors.Join(err, p.close()) }()
	desc = p.desc
	if desc.Tenant != tenant || !desc.isSource() {
		return desc, nil, errors.New("select requires source parts from the requested tenant")
	}

	var sealed sourceRun
	var decoder sampleDecoder
	var counts sampleCounts
	for range desc.SourceRows {
		if err := ctx.Err(); err != nil {
			return desc, nil, err
		}
		ls, err := p.readSourceRowKey()
		if err != nil {
			return desc, nil, err
		}
		if order.seen && labels.Compare(order.previous, ls) >= 0 {
			return desc, nil, errors.New("unordered source row keys")
		}
		order.previous, order.seen = ls, true
		r, err := p.readRunIndex()
		if err != nil {
			return desc, nil, err
		}
		if err := p.readSourceRun(r, &sealed); err != nil {
			return desc, nil, err
		}
		points, err := decoder.decode(ctx, sealed)
		if err != nil {
			return desc, nil, err
		}
		counts.sourceRows++
		counts.sourceChunks += uint64(len(sealed.chunks))
		counts.addSamples(points)
		if !sourceRunMatches(sealed, start, end, ls, matchers) {
			continue
		}
		first := sort.Search(len(points), func(i int) bool { return points[i].Timestamp >= start })
		last := sort.Search(len(points), func(i int) bool { return points[i].Timestamp > end })
		rows = append(rows, newHistoricalSeries(ls, points[first:last], sealed.chunks))
	}
	if !counts.match(desc) {
		return desc, nil, errors.New("selected part counts differ from descriptor")
	}
	return desc, rows, p.finish()
}

func sourceRunMatches(r sourceRun, start, end int64, ls labels.Labels, matchers []*labels.Matcher) bool {
	return matchLabels(ls, matchers) && sourceRunOverlaps(r, start, end)
}

func matchLabels(ls labels.Labels, matchers []*labels.Matcher) bool {
	for _, m := range matchers {
		if !m.Matches(ls.Get(m.Name)) {
			return false
		}
	}
	return true
}

func sourceRunOverlaps(r sourceRun, start, end int64) bool {
	return (sourceWindow{start, end}).countChunks(r) != 0
}

func mergeImportedSeries(ctx context.Context, sets []storage.SeriesSet) ([]RawSeries, error) {
	result := make([]RawSeries, 0)
	err := visitImportedSeries(ctx, sets, false, func(ls labels.Labels, points []sample, _ bool) error {
		out := RawSeries{Labels: ls, Samples: make([]RawSample, 0, len(points))}
		for _, point := range points {
			raw := RawSample{Timestamp: point.Timestamp, StartTimestamp: point.StartTimestamp}
			if point.Histogram == nil {
				raw.FloatBits = strconv.FormatUint(math.Float64bits(point.Value), 16)
			} else {
				var err error
				raw.Histogram, err = point.Histogram.Marshal()
				if err != nil {
					return err
				}
			}
			out.Samples = append(out.Samples, raw)
		}
		result = append(result, out)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// visitImportedSeries reports whether the sample slice belongs to this row
// and can be retained. Overlaps and generic iterators borrow merge scratch.
func visitImportedSeries(ctx context.Context, sets []storage.SeriesSet, keepEmpty bool, visit func(labels.Labels, []sample, bool) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var next func() bool
	var at func() (storage.Series, []storage.Series)
	var mergeErr func() error
	if merged := newImportedMerge(sets); merged != nil {
		next, at = merged.next, merged.at
	} else {
		var overlap []storage.Series
		merged := storage.NewMergeSeriesSet(sets, 0, func(rows ...storage.Series) storage.Series {
			overlap = rows
			return rows[0]
		})
		next, mergeErr = merged.Next, merged.Err
		at = func() (storage.Series, []storage.Series) {
			overlap = nil
			series := merged.At()
			return series, overlap
		}
	}
	lease := selectmem.From(ctx)
	var scratch []sample
	defer func() { lease.Release(int64(cap(scratch)) * int64(unsafe.Sizeof(sample{}))) }()
	for next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		series, overlap := at()
		var points []sample
		row, historical := series.(*historicalSeries)
		owned := historical && overlap == nil
		if owned {
			points = row.points
		} else {
			clear(scratch)
			scratch = scratch[:0]
			if overlap != nil {
				var err error
				scratch, err = appendHistoricalSamples(ctx, scratch, overlap, lease)
				if err != nil {
					return err
				}
			} else {
				it := series.Iterator(nil)
				for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
					if err := ctx.Err(); err != nil {
						return err
					}
					if err := selectmem.Grow(ctx, lease, &scratch, 1); err != nil {
						return err
					}
					scratch = append(scratch, sampleFromIterator(it, typ))
				}
				if err := it.Err(); err != nil {
					return err
				}
			}
			points = scratch
		}
		if len(points) != 0 || keepEmpty {
			if err := visit(series.Labels(), points, owned); err != nil {
				return err
			}
		}
	}
	if mergeErr != nil {
		return errors.Join(ctx.Err(), mergeErr())
	}
	return ctx.Err()
}

// importedMerge follows the insertion and removal order of storage.NewMergeSeriesSet.
// The order within an equal-label group matters when samples have the same timestamp.
type importedMerge struct {
	queue importedMergeHeap
	group []*importedSeriesSet
	rows  []storage.Series
}

func newImportedMerge(sets []storage.SeriesSet) *importedMerge {
	if len(sets) < 2 {
		return nil
	}
	for _, set := range sets {
		if _, ok := set.(*importedSeriesSet); !ok {
			return nil
		}
	}
	merged := &importedMerge{queue: make(importedMergeHeap, 0, len(sets))}
	for _, set := range sets {
		merged.advance(set.(*importedSeriesSet))
	}
	return merged
}

func (m *importedMerge) advance(set *importedSeriesSet) {
	if set.Next() {
		set.mergeLabels = set.current.Labels()
		heap.Push(&m.queue, set)
	}
}

func (m *importedMerge) next() bool {
	for _, set := range m.group {
		m.advance(set)
	}
	m.group = m.group[:0]
	if len(m.queue) == 0 {
		return false
	}
	key := m.queue[0].mergeLabels
	for len(m.queue) != 0 && labels.Equal(key, m.queue[0].mergeLabels) {
		m.group = append(m.group, heap.Pop(&m.queue).(*importedSeriesSet))
	}
	return true
}

func (m *importedMerge) at() (storage.Series, []storage.Series) {
	first := m.group[0].current
	if len(m.group) == 1 {
		return first, nil
	}
	m.rows = m.rows[:0]
	for _, set := range m.group {
		m.rows = append(m.rows, set.current)
	}
	return first, m.rows
}

type importedMergeHeap []*importedSeriesSet

func (h importedMergeHeap) Len() int      { return len(h) }
func (h importedMergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h importedMergeHeap) Less(i, j int) bool {
	a, b := h[i].mergeLabels, h[j].mergeLabels
	return !labels.Equal(a, b) && labels.Compare(a, b) < 0
}

func (h *importedMergeHeap) Push(x any) { *h = append(*h, x.(*importedSeriesSet)) }
func (h *importedMergeHeap) Pop() any {
	last := len(*h) - 1
	set := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return set
}

type importedSeriesSet struct {
	remaining   []storage.Series
	current     storage.Series
	mergeLabels labels.Labels
}

func (s *importedSeriesSet) Next() bool {
	if len(s.remaining) == 0 {
		return false
	}
	s.current = s.remaining[0]
	s.remaining = s.remaining[1:]
	return true
}

func (s *importedSeriesSet) At() storage.Series              { return s.current }
func (*importedSeriesSet) Err() error                        { return nil }
func (*importedSeriesSet) Warnings() annotations.Annotations { return nil }

type importedSamples []sample

func (s importedSamples) Get(i int) chunks.Sample { return importedSample(s[i]) }
func (s importedSamples) Len() int                { return len(s) }

type importedSample sample

func (s importedSample) T() int64   { return s.Timestamp }
func (s importedSample) ST() int64  { return s.StartTimestamp }
func (s importedSample) F() float64 { return s.Value }

func (s importedSample) H() *histogram.Histogram {
	if s.Histogram != nil {
		return s.Histogram.Int
	}
	return nil
}

func (s importedSample) FH() *histogram.FloatHistogram {
	if s.Histogram != nil {
		return s.Histogram.Float
	}
	return nil
}

func (s importedSample) Type() chunkenc.ValueType {
	switch {
	case s.H() != nil:
		return chunkenc.ValHistogram
	case s.FH() != nil:
		return chunkenc.ValFloatHistogram
	default:
		return chunkenc.ValFloat
	}
}

func (s importedSample) Copy() chunks.Sample {
	if s.Histogram != nil {
		h := *s.Histogram
		if h.Int != nil {
			h.Int = h.Int.Copy()
		} else {
			h.Float = h.Float.Copy()
		}
		s.Histogram = &h
	}
	return s
}
