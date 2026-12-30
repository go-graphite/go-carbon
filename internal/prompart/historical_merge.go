package prompart

import (
	"cmp"
	"container/heap"
	"context"
	"slices"
	"unsafe"

	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

type historicalSeries struct {
	labels     labels.Labels
	points     importedSamples
	firstChunk blockBounds
	moreChunks []blockBounds
}

func newHistoricalSeries(ls labels.Labels, points []sample, chunks []sourceChunk) *historicalSeries {
	row := &historicalSeries{}
	row.reset(ls, slices.Clone(points), chunks)
	return row
}

func (s *historicalSeries) reset(ls labels.Labels, points []sample, chunks []sourceChunk) {
	s.labels, s.points = ls, points
	s.firstChunk = blockBounds{}
	s.moreChunks = s.moreChunks[:0]
	if len(chunks) != 0 {
		s.firstChunk = blockBounds{min: chunks[0].MinTime, max: chunks[0].MaxTime}
		s.moreChunks = slices.Grow(s.moreChunks, len(chunks)-1)
		for _, chunk := range chunks[1:] {
			s.moreChunks = append(s.moreChunks, blockBounds{min: chunk.MinTime, max: chunk.MaxTime})
		}
	}
}

func (s *historicalSeries) Labels() labels.Labels { return s.labels }

func (s *historicalSeries) Iterator(chunkenc.Iterator) chunkenc.Iterator {
	return storage.NewListSeriesIterator(s.points)
}

type historicalCursor struct {
	row        *historicalSeries
	point      int
	chunk      blockBounds
	moreChunks []blockBounds
	order      int
}

func (c *historicalCursor) sample() sample { return c.row.points[c.point] }

func (c *historicalCursor) advanceChunk() {
	for len(c.moreChunks) > 0 && c.sample().Timestamp > c.chunk.max {
		c.chunk, c.moreChunks = c.moreChunks[0], c.moreChunks[1:]
	}
}

type historicalHeap []*historicalCursor

func (h historicalHeap) Len() int      { return len(h) }
func (h historicalHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h historicalHeap) Less(i, j int) bool {
	a, b := h[i], h[j]
	if at, bt := a.sample().Timestamp, b.sample().Timestamp; at != bt {
		return at < bt
	}
	return cmp.Or(cmp.Compare(a.chunk.min, b.chunk.min),
		cmp.Compare(a.chunk.max, b.chunk.max), cmp.Compare(a.order, b.order)) < 0
}

func (h *historicalHeap) Push(x any) { *h = append(*h, x.(*historicalCursor)) }

func (h *historicalHeap) Pop() any {
	last := len(*h) - 1
	cursor := (*h)[last]
	*h = (*h)[:last]
	return cursor
}

// Only label groups shared by several blocks need a sample heap.
func appendHistoricalSamples(ctx context.Context, out []sample, sources []storage.Series, lease *selectmem.Lease) ([]sample, error) {
	scratch := int64(len(sources)) * int64(unsafe.Sizeof(historicalCursor{})+unsafe.Sizeof((*historicalCursor)(nil)))
	if err := lease.Charge(ctx, scratch); err != nil {
		return out, err
	}
	defer lease.Release(scratch)
	cursors := make([]historicalCursor, len(sources))
	queue := make(historicalHeap, 0, len(sources))
	for i, source := range sources {
		row := source.(*historicalSeries)
		if len(row.points) == 0 {
			continue
		}
		c := &cursors[i]
		*c = historicalCursor{row: row, chunk: row.firstChunk, moreChunks: row.moreChunks, order: i}
		c.advanceChunk()
		queue = append(queue, c)
	}
	heap.Init(&queue)
	var previous *historicalSeries
	var previousPoint int
	for len(queue) != 0 {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		winner := *queue[0]
		timestamp := winner.sample().Timestamp
		for len(queue) != 0 && queue[0].sample().Timestamp == timestamp {
			cursor := queue[0]
			if preferHistoricalSample(cursor.sample(), winner.sample()) {
				winner = *cursor
			}
			cursor.point++
			if cursor.point == len(cursor.row.points) {
				heap.Pop(&queue)
			} else {
				cursor.advanceChunk()
				heap.Fix(&queue, 0)
			}
		}
		point := winner.sample()
		if winner.row != previous || winner.point != previousPoint+1 {
			point = withoutCounterResetHint(point)
		}
		if err := selectmem.Grow(ctx, lease, &out, 1); err != nil {
			return out, err
		}
		out = append(out, point)
		previous, previousPoint = winner.row, winner.point
	}
	return out, nil
}

// Mimir 3.0.1 prefers the higher sample type, then greater values for floats
// or greater count followed by sum for histograms of the same type. Float
// comparisons with NaN, including staleness markers, keep the current sample.
// We compare candidates in chunk order. The Mimir oracle can choose different
// winners for these ties, including across identical requests.
func preferHistoricalSample(candidate, current sample) bool {
	if candidate.Histogram == nil && current.Histogram == nil {
		return candidate.Value > current.Value
	}
	candidateType, currentType := importedSample(candidate).Type(), importedSample(current).Type()
	if candidateType != currentType {
		return candidateType > currentType
	}
	switch candidateType {
	case chunkenc.ValHistogram:
		a, b := importedSample(candidate).H(), importedSample(current).H()
		if a.Count != b.Count {
			return a.Count > b.Count
		}
		return a.Sum > b.Sum
	case chunkenc.ValFloatHistogram:
		a, b := importedSample(candidate).FH(), importedSample(current).FH()
		if a.Count != b.Count {
			return a.Count > b.Count
		}
		return a.Sum > b.Sum
	default:
		return false
	}
}

func withoutCounterResetHint(point sample) sample {
	if h := importedSample(point).H(); h != nil && h.CounterResetHint != histogram.GaugeType && h.CounterResetHint != histogram.UnknownCounterReset {
		wire, value := *point.Histogram, *h
		value.CounterResetHint = histogram.UnknownCounterReset
		wire.Int = &value
		point.Histogram = &wire
	} else if h := importedSample(point).FH(); h != nil && h.CounterResetHint != histogram.GaugeType && h.CounterResetHint != histogram.UnknownCounterReset {
		wire, value := *point.Histogram, *h
		value.CounterResetHint = histogram.UnknownCounterReset
		wire.Float = &value
		point.Histogram = &wire
	}
	return point
}
