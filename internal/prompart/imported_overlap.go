package prompart

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"sort"
	"strconv"

	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/tombstones"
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
	if desc.Tenant != tenant || desc.Version != localSourceVersion {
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
		selected := importedSamples(slices.Clone(points[first:last]))
		rows = append(rows, &storage.SeriesEntry{
			Lset: ls,
			SampleIteratorFn: func(chunkenc.Iterator) chunkenc.Iterator {
				return storage.NewListSeriesIterator(selected)
			},
		})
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
	return countSourceChunks(r, start, end) != 0
}

func countSourceChunks(r sourceRun, start, end int64) int64 {
	// A chunk may span the window without containing any sample in it.
	// The empty iterator must still occupy its place in the merge's series heap.
	var count int64
	for _, c := range r.chunks {
		if c.MaxTime >= start && c.MinTime <= end &&
			!(tombstones.Interval{Mint: c.MinTime, Maxt: c.MaxTime}).IsSubrange(r.deleted) {
			count++
		}
	}
	return count
}

// Use the query-time merge used by Prometheus TSDB. At an equal timestamp
// the chain keeps the heap winner for this iterator order and skips the rest.
// Unequal duplicate values have no newest-block or largest-value guarantee.
func mergeImportedSeries(ctx context.Context, sets []storage.SeriesSet) ([]RawSeries, error) {
	result := make([]RawSeries, 0)
	err := visitImportedSeries(ctx, sets, func(ls labels.Labels, points []sample) error {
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

func visitImportedSeries(ctx context.Context, sets []storage.SeriesSet, visit func(labels.Labels, []sample) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	merged := storage.NewMergeSeriesSet(sets, 0, storage.ChainedSeriesMerge)
	var points []sample
	for merged.Next() {
		series := merged.At()
		it := series.Iterator(nil)
		clear(points)
		points = points[:0]
		for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			points = append(points, sampleFromIterator(it, typ))
		}
		if err := it.Err(); err != nil {
			return err
		}
		if len(points) != 0 {
			if err := visit(series.Labels(), points); err != nil {
				return err
			}
		}
	}
	return errors.Join(ctx.Err(), merged.Err())
}

type importedSeriesSet struct {
	remaining []storage.Series
	current   storage.Series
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

func (s importedSamples) Get(i int) chunks.Sample { return s[i] }
func (s importedSamples) Len() int                { return len(s) }

func (s sample) T() int64   { return s.Timestamp }
func (s sample) ST() int64  { return s.StartTimestamp }
func (s sample) F() float64 { return s.Value }

func (s sample) H() *histogram.Histogram {
	if s.Histogram != nil {
		return s.Histogram.Int
	}
	return nil
}

func (s sample) FH() *histogram.FloatHistogram {
	if s.Histogram != nil {
		return s.Histogram.Float
	}
	return nil
}

func (s sample) Type() chunkenc.ValueType {
	switch {
	case s.H() != nil:
		return chunkenc.ValHistogram
	case s.FH() != nil:
		return chunkenc.ValFloatHistogram
	default:
		return chunkenc.ValFloat
	}
}

func (s sample) Copy() chunks.Sample {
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
