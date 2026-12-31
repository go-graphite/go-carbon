package prompart

import (
	"container/heap"
	"context"
	"fmt"
	"slices"
	"unsafe"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	"github.com/go-graphite/go-carbon/mimirblocks"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/tombstones"
	"google.golang.org/protobuf/encoding/protowire"
)

// SelectEncodedHistory keeps the verified chunks for an in-process raw Select.
// A false result allows the caller to use the ordinary sample representation.
func (r *HistoryReader) SelectEncodedHistory(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits, maxChunkBytes int64) ([]prom.SelectSeries, int64, bool, error) {
	if req.LabelsOnly || req.Mode != 0 {
		return nil, 0, false, nil
	}
	accounting := queryAccounting{limits: limits, maxChunkBytes: maxChunkBytes}
	var rows []prom.SelectSeries
	var handled bool
	err := r.visitLimitedSelectBlocks(ctx, req, limits, func(plan selectPlan, blocks []*mimirblocks.Block) error {
		var err error
		rows, handled, err = selectEncodedHistoryBlocks(ctx, blocks, plan, &accounting, req.KeepSourceSeries)
		return err
	})
	return rows, accounting.chunkBytes, handled || err != nil, err
}

func selectEncodedHistoryBlocks(ctx context.Context, blocks []*mimirblocks.Block, plan selectPlan, accounting *queryAccounting, keepSourceSeries bool) ([]prom.SelectSeries, bool, error) {
	var sets []storage.SeriesSet
	lease := selectmem.From(ctx)
	var verifier historyRunVerifier
	err := mimirblocks.VisitOpenBlocks(ctx, blocks, plan.window.start, plan.window.end, func(block *mimirblocks.Block) error {
		var rows []storage.Series
		err := visitHistoryRuns(ctx, block, plan, accounting, true, func(key labels.Labels, run sourceRun) error {
			row, err := verifier.verify(ctx, key, run, plan.window, accounting)
			if err != nil {
				return err
			}
			if err := selectmem.Grow(ctx, lease, &rows, 1); err != nil {
				return err
			}
			rows = append(rows, row)
			return nil
		})
		if err != nil {
			return err
		}
		if err := selectmem.Grow(ctx, lease, &sets, 1); err != nil {
			return err
		}
		if err := lease.Charge(ctx, int64(unsafe.Sizeof(importedSeriesSet{}))); err != nil {
			return err
		}
		sets = append(sets, &importedSeriesSet{remaining: rows})
		return nil
	})
	if err != nil {
		return nil, true, err
	}
	return collectEncodedHistory(ctx, sets, keepSourceSeries)
}

type historyRunVerifier struct {
	iterator       chunkenc.Iterator
	intHistogram   histogram.Histogram
	floatHistogram histogram.FloatHistogram
}

type encodedHistoryRun struct {
	labels     labels.Labels
	chunks     []sourceChunk
	deleted    tombstones.Intervals
	window     sourceWindow
	frameBytes int64
	nonempty   bool
	floatOnly  bool
}

func (v *historyRunVerifier) verify(ctx context.Context, key labels.Labels, run sourceRun, window sourceWindow,
	accounting *queryAccounting,
) (*encodedHistoryRun, error) {
	lease := selectmem.From(ctx)
	if err := lease.Charge(ctx, int64(unsafe.Sizeof(encodedHistoryRun{}))); err != nil {
		return nil, err
	}
	row := &encodedHistoryRun{labels: key, window: window, floatOnly: true}
	deleted := run.deleted
	var count int64
	visit := func(it chunkenc.Iterator, typ chunkenc.ValueType) error {
		t := it.AtT()
		if t < window.start || t > window.end {
			return nil
		}
		count++
		switch typ {
		case chunkenc.ValFloat:
			// A fixed64 value and at most ten bytes for the timestamp delta.
			row.frameBytes += 18
		case chunkenc.ValHistogram:
			_, h := it.AtHistogram(&v.intHistogram)
			row.frameBytes += 128 + 14*int64(len(h.PositiveSpans)+len(h.NegativeSpans)+
				len(h.PositiveBuckets)+len(h.NegativeBuckets)+len(h.CustomValues))
			row.floatOnly = false
		case chunkenc.ValFloatHistogram:
			_, h := it.AtFloatHistogram(&v.floatHistogram)
			row.frameBytes += 128 + 14*int64(len(h.PositiveSpans)+len(h.NegativeSpans)+
				len(h.PositiveBuckets)+len(h.NegativeBuckets)+len(h.CustomValues))
			row.floatOnly = false
		}
		return nil
	}
	for _, chunk := range run.chunks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var err error
		v.iterator, deleted, err = scanSourceChunk(chunk, v.iterator, deleted, visit)
		if err != nil {
			return nil, fmt.Errorf("decode source chunk %d: %w", chunk.Ref, err)
		}
	}
	if err := accounting.addSamples(count); err != nil {
		return nil, err
	}
	if count != 0 {
		n := int64(len(run.chunks))*int64(unsafe.Sizeof(sourceChunk{})) +
			int64(len(run.deleted))*int64(unsafe.Sizeof(tombstones.Interval{}))
		for _, chunk := range run.chunks {
			n += int64(len(chunk.Chunk.Bytes()))
		}
		if err := lease.Charge(ctx, n); err != nil {
			return nil, err
		}
		row.nonempty = true
		row.chunks = make([]sourceChunk, 0, len(run.chunks))
		row.deleted = slices.Clone(run.deleted)
		for _, source := range run.chunks {
			// ChunkContext returns a fresh wrapper around borrowed bytes.
			source.Chunk.Reset(slices.Clone(source.Chunk.Bytes()))
			row.chunks = append(row.chunks, source)
		}
	}
	return row, nil
}

func collectEncodedHistory(ctx context.Context, sets []storage.SeriesSet, keepEmpty bool) ([]prom.SelectSeries, bool, error) {
	lease := selectmem.From(ctx)
	var next func() bool
	var at func() (storage.Series, []storage.Series)
	switch len(sets) {
	case 0:
		return nil, true, ctx.Err()
	case 1:
		set := sets[0]
		next = set.Next
		at = func() (storage.Series, []storage.Series) { return set.At(), nil }
	default:
		merged := newImportedMerge(sets)
		next, at = merged.next, merged.at
	}

	var out []prom.SelectSeries
	for next() {
		if err := ctx.Err(); err != nil {
			return nil, true, err
		}
		first, overlap := at()
		row := first.(*encodedHistoryRun)
		series := prom.SelectSeries{Labels: row.labels}
		frameBytes := row.frameBytes
		if len(overlap) == 0 {
			if row.nonempty {
				series.Encoded = row
			}
		} else {
			frameBytes = 0
			n := int64(unsafe.Sizeof(encodedHistoryGroup{})) + 2*int64(len(overlap))*int64(unsafe.Sizeof((*encodedHistoryRun)(nil)))
			if err := lease.Charge(ctx, n); err != nil {
				return nil, true, err
			}
			group := &encodedHistoryGroup{labels: row.labels, floatOnly: true}
			for _, source := range overlap {
				run := source.(*encodedHistoryRun)
				if run.nonempty {
					group.runs = append(group.runs, run)
					group.floatOnly = group.floatOnly && run.floatOnly
					frameBytes += run.frameBytes
				}
			}
			if len(group.runs) != 0 {
				series.Encoded = group
			}
		}
		if series.Encoded == nil && !keepEmpty {
			continue
		}
		// If decoded samples might have exceeded the existing Select frame
		// limit, let the old path check the exact merged frame and status.
		frameBytes += 22 // Tags and length prefixes for both scalar columns.
		series.Labels.Range(func(l labels.Label) {
			n := protowire.SizeTag(1) + protowire.SizeBytes(len(l.Name)) +
				protowire.SizeTag(2) + protowire.SizeBytes(len(l.Value))
			frameBytes += int64(protowire.SizeTag(1) + protowire.SizeBytes(n))
		})
		if frameBytes > prom.MaxSelectFrame {
			return nil, false, nil
		}
		if err := selectmem.Grow(ctx, lease, &out, 1); err != nil {
			return nil, true, err
		}
		out = append(out, series)
	}
	return out, true, ctx.Err()
}

func (r *encodedHistoryRun) Labels() labels.Labels { return r.labels }
func (r *encodedHistoryRun) FloatOnly() bool       { return r.floatOnly }

func (r *encodedHistoryRun) Iterator(reuse chunkenc.Iterator) chunkenc.Iterator {
	it, ok := reuse.(*historyRunIterator)
	if !ok {
		it = &historyRunIterator{}
	}
	it.reset(r)
	return it
}

type historySamplePosition struct {
	point sample
	typ   chunkenc.ValueType
}

func (p *historySamplePosition) At() (int64, float64) { return p.point.Timestamp, p.point.Value }
func (p *historySamplePosition) AtT() int64           { return p.point.Timestamp }
func (p *historySamplePosition) AtST() int64          { return p.point.StartTimestamp }

func (p *historySamplePosition) AtHistogram(dst *histogram.Histogram) (int64, *histogram.Histogram) {
	h := importedSample(p.point).H()
	if h != nil {
		if dst == nil {
			dst = h.Copy()
		} else {
			h.CopyTo(dst)
		}
	} else {
		dst = nil
	}
	return p.point.Timestamp, dst
}

func (p *historySamplePosition) AtFloatHistogram(dst *histogram.FloatHistogram) (int64, *histogram.FloatHistogram) {
	if h := importedSample(p.point).H(); h != nil {
		return p.point.Timestamp, h.ToFloat(dst)
	}
	h := importedSample(p.point).FH()
	if h != nil {
		if dst == nil {
			dst = h.Copy()
		} else {
			h.CopyTo(dst)
		}
	} else {
		dst = nil
	}
	return p.point.Timestamp, dst
}

type historyRunIterator struct {
	historySamplePosition
	run     *encodedHistoryRun
	chunk   int
	decoder chunkenc.Iterator
	deleted tombstones.Intervals
	ordinal int
	order   int
	done    bool
	err     error
}

func (it *historyRunIterator) reset(run *encodedHistoryRun) {
	*it = historyRunIterator{run: run, chunk: -1, decoder: it.decoder, deleted: run.deleted}
}

func (it *historyRunIterator) Next() chunkenc.ValueType {
	if it.done {
		return chunkenc.ValNone
	}
	if it.chunk < 0 && !it.nextChunk() {
		return chunkenc.ValNone
	}
	for {
		typ := it.decoder.Next()
		if typ == chunkenc.ValNone {
			it.err = it.decoder.Err()
			if it.err != nil || !it.nextChunk() {
				it.done = true
				return chunkenc.ValNone
			}
			continue
		}
		t := it.decoder.AtT()
		if t > it.run.window.end {
			it.done = true
			return chunkenc.ValNone
		}
		var removed bool
		it.deleted, removed = advanceSourceDeletions(it.deleted, t)
		if removed || t < it.run.window.start {
			continue
		}
		it.point = sampleFromIterator(it.decoder, typ)
		it.typ = typ
		it.ordinal++
		return typ
	}
}

func (it *historyRunIterator) nextChunk() bool {
	it.chunk++
	if it.chunk >= len(it.run.chunks) {
		it.done = true
		return false
	}
	it.decoder = it.run.chunks[it.chunk].Chunk.Iterator(it.decoder)
	return true
}

// The alias distinguishes Prometheus Seek from io.Seeker in vet's
// standard-method signature check.
type historyTimestamp = int64

func (it *historyRunIterator) Seek(t historyTimestamp) chunkenc.ValueType {
	if it.done {
		return chunkenc.ValNone
	}
	for it.typ == chunkenc.ValNone || it.AtT() < t {
		if it.Next() == chunkenc.ValNone {
			return chunkenc.ValNone
		}
	}
	return it.typ
}

func (it *historyRunIterator) Err() error { return it.err }

type encodedHistoryGroup struct {
	labels    labels.Labels
	runs      []*encodedHistoryRun
	floatOnly bool
}

func (g *encodedHistoryGroup) Labels() labels.Labels { return g.labels }
func (g *encodedHistoryGroup) FloatOnly() bool       { return g.floatOnly }

func (g *encodedHistoryGroup) Iterator(reuse chunkenc.Iterator) chunkenc.Iterator {
	it, ok := reuse.(*historyGroupIterator)
	if !ok {
		it = &historyGroupIterator{}
	}
	it.reset(g.runs)
	return it
}

type historyRunHeap []*historyRunIterator

func (h historyRunHeap) Len() int      { return len(h) }
func (h historyRunHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h historyRunHeap) Less(i, j int) bool {
	a, b := h[i], h[j]
	if a.AtT() != b.AtT() {
		return a.AtT() < b.AtT()
	}
	ca, cb := a.run.chunks[a.chunk], b.run.chunks[b.chunk]
	if ca.MinTime != cb.MinTime {
		return ca.MinTime < cb.MinTime
	}
	if ca.MaxTime != cb.MaxTime {
		return ca.MaxTime < cb.MaxTime
	}
	return a.order < b.order
}
func (h *historyRunHeap) Push(x any) { *h = append(*h, x.(*historyRunIterator)) }
func (h *historyRunHeap) Pop() any {
	last := len(*h) - 1
	cursor := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return cursor
}

type historyGroupIterator struct {
	historySamplePosition
	cursors         []historyRunIterator
	queue           historyRunHeap
	previous        *historyRunIterator
	previousOrdinal int
	initialized     bool
	done            bool
	err             error
}

func (it *historyGroupIterator) reset(runs []*encodedHistoryRun) {
	cursors := slices.Grow(it.cursors, max(0, len(runs)-len(it.cursors)))
	if len(cursors) > len(runs) {
		clear(cursors[len(runs):])
	}
	queue := it.queue
	clear(queue)
	*it = historyGroupIterator{cursors: cursors[:len(runs)], queue: queue[:0]}
	for i, run := range runs {
		it.cursors[i].reset(run)
		it.cursors[i].order = i
	}
}

func (it *historyGroupIterator) Next() chunkenc.ValueType {
	if it.done {
		return chunkenc.ValNone
	}
	if !it.initialized {
		it.initialized = true
		for i := range it.cursors {
			cursor := &it.cursors[i]
			if cursor.Next() != chunkenc.ValNone {
				it.queue = append(it.queue, cursor)
			} else if err := cursor.Err(); err != nil {
				it.done, it.err = true, err
				return chunkenc.ValNone
			}
		}
		heap.Init(&it.queue)
	}
	if len(it.queue) == 0 {
		it.done = true
		return chunkenc.ValNone
	}
	winner := it.queue[0]
	pos, ordinal := winner.historySamplePosition, winner.ordinal
	for len(it.queue) != 0 && it.queue[0].AtT() == pos.AtT() {
		cursor := it.queue[0]
		if preferHistoricalSample(cursor.point, pos.point) {
			winner, pos, ordinal = cursor, cursor.historySamplePosition, cursor.ordinal
		}
		if cursor.Next() != chunkenc.ValNone {
			heap.Fix(&it.queue, 0)
		} else {
			if err := cursor.Err(); err != nil {
				it.done, it.err = true, err
				return chunkenc.ValNone
			}
			heap.Pop(&it.queue)
		}
	}
	if pos.typ != chunkenc.ValFloat && (winner != it.previous || ordinal != it.previousOrdinal+1) {
		pos.point = withoutCounterResetHint(pos.point)
	}
	it.historySamplePosition = pos
	it.previous, it.previousOrdinal = winner, ordinal
	return pos.typ
}

func (it *historyGroupIterator) Seek(t historyTimestamp) chunkenc.ValueType {
	if it.done {
		return chunkenc.ValNone
	}
	for it.typ == chunkenc.ValNone || it.AtT() < t {
		if it.Next() == chunkenc.ValNone {
			return chunkenc.ValNone
		}
	}
	return it.typ
}

func (it *historyGroupIterator) Err() error { return it.err }
