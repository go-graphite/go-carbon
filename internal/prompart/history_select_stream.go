package prompart

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"unsafe"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	"github.com/go-graphite/go-carbon/mimirblocks"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/storage"
)

// VisitSelectRows visits merged rows from a file-backed history mount. The
// callback borrows each row through its return. Callers must stage the reply
// until this method succeeds: a later row can reject the entire query.
func (r *HistoryReader) VisitSelectRows(ctx context.Context, req prom.SelectRequest, limits promwire.QueryLimits, maxChunkBytes int64, visit func(prom.SelectSeries) error) (int64, error) {
	var chunkBytes int64
	windows := selectReadWindows(req)
	err := r.visitLimitedSelectBlocks(ctx, req, limits, func(plan selectPlan, blocks []*mimirblocks.Block) error {
		if plan.labelsOnly {
			limits.MaxSamples = 0
		}
		accounting := queryAccounting{
			limits: limits, maxChunkBytes: maxChunkBytes,
			memory: selectmem.From(ctx), memoryContext: ctx,
		}
		defer func() {
			accounting.series, accounting.key = nil, nil
			accounting.memory.Release(accounting.memoryBytes)
		}()

		// A single block already yields rows in response order. Validate
		// source limits and encode in one pass, without a merge cursor.
		if block, one := singleHistoryBlock(blocks, plan.window); one {
			if block == nil {
				return ctx.Err()
			}
			accounting.uniqueRows = true
			var wireErr error
			err := visitHistoryBlockRows(ctx, block, plan, &accounting, false, func(key labels.Labels, points []sample, _ []sourceChunk) error {
				if wireErr != nil {
					return nil
				}
				row, keep := selectSampleRow(key, points, windows, req.KeepSourceSeries || plan.labelsOnly)
				if !keep {
					return nil
				}
				err := visit(row)
				if errors.Is(err, promwire.ErrUnsupportedValue) || errors.Is(err, promwire.ErrSelectFrameSize) {
					// Source failures have precedence over wire validation.
					wireErr = err
					return nil
				}
				return err
			})
			chunkBytes = accounting.chunkBytes
			if err != nil {
				return err
			}
			return wireErr
		}

		// Overlapping blocks can discover different failures in merge
		// order. Check in source order on the same pin first.
		err := mimirblocks.VisitOpenBlocks(ctx, blocks, plan.window.start, plan.window.end, func(block *mimirblocks.Block) error {
			return visitHistoryBlockRows(ctx, block, plan, &accounting, false, func(labels.Labels, []sample, []sourceChunk) error { return nil })
		})
		chunkBytes = accounting.chunkBytes
		if err != nil {
			return err
		}
		accounting.series, accounting.key = nil, nil
		accounting.memory.Release(accounting.memoryBytes)
		accounting.memoryBytes = 0
		return streamHistoryRows(ctx, blocks, plan, promwire.QueryLimits{}, req.KeepSourceSeries, windows, visit)
	})
	return chunkBytes, err
}

func singleHistoryBlock(blocks []*mimirblocks.Block, window sourceWindow) (*mimirblocks.Block, bool) {
	var only *mimirblocks.Block
	for _, block := range blocks {
		if !block.Overlaps(window.start, window.end) {
			continue
		}
		if only != nil {
			return nil, false
		}
		only = block
	}
	return only, true
}

// VisitSelectChunkRows is the bounded equivalent of SelectSourceChunks on a
// file mount. The limit pass preserves block order and checks tombstones
// before any rows are returned. The merge retains only the current label group.
func (r *HistoryReader) VisitSelectChunkRows(ctx context.Context, req prom.SelectRequest, limits promwire.QueryLimits, maxChunkBytes int64, visit func(prom.SelectChunkSeries) error) (int64, error) {
	var chunkBytes int64
	err := r.visitLimitedSelectBlocks(ctx, req, limits, func(plan selectPlan, blocks []*mimirblocks.Block) error {
		accounting := queryAccounting{
			limits: limits, maxChunkBytes: maxChunkBytes,
			memory: selectmem.From(ctx), memoryContext: ctx,
		}
		err := mimirblocks.VisitOpenBlocks(ctx, blocks, plan.window.start, plan.window.end, func(block *mimirblocks.Block) error {
			return visitHistoryChunks(ctx, block, plan, &accounting, false, nil)
		})
		chunkBytes = accounting.chunkBytes
		accounting.series, accounting.key = nil, nil
		accounting.memory.Release(accounting.memoryBytes)
		if err != nil {
			return err
		}
		return visitOrderedHistorySets(ctx, blocks, plan,
			func(block *mimirblocks.Block, order int, yield func(storage.Series) bool) error {
				var accounting queryAccounting
				return visitHistoryChunks(ctx, block, plan, &accounting, false, func(ls labels.Labels, chunks []prompb.Chunk) error {
					row := &orderedHistoryChunkRow{selectChunkRow: selectChunkRow{
						SeriesEntry: storage.SeriesEntry{Lset: ls}, chunks: chunks,
					}, order: order}
					if !yield(row) {
						return errStopSelectRows
					}
					return nil
				})
			}, func(sets []storage.SeriesSet) error { return mergeHistoryChunkRows(ctx, sets, visit) })
	})
	return chunkBytes, err
}

type orderedHistoryChunkRow struct {
	selectChunkRow
	order int
}

func mergeHistoryChunkRows(ctx context.Context, sets []storage.SeriesSet, visit func(prom.SelectChunkSeries) error) error {
	lease := selectmem.From(ctx)
	var overlap []storage.Series
	merged := storage.NewMergeSeriesSet(sets, 0, func(rows ...storage.Series) storage.Series {
		overlap = rows
		return rows[0]
	})
	var scratch []prompb.Chunk
	defer func() { lease.Release(int64(cap(scratch)) * int64(unsafe.Sizeof(prompb.Chunk{}))) }()
	for merged.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		overlap = nil
		row := merged.At().(*orderedHistoryChunkRow)
		selected := row.chunks
		if len(overlap) != 0 {
			// The batch path appends payloads in block order, then sorts
			// stably by time bounds. Restore block order for equal bounds.
			slices.SortFunc(overlap, func(a, b storage.Series) int {
				return cmp.Compare(a.(*orderedHistoryChunkRow).order, b.(*orderedHistoryChunkRow).order)
			})
			var count int
			for _, series := range overlap {
				count += len(series.(*orderedHistoryChunkRow).chunks)
			}
			if err := selectmem.Grow(ctx, lease, &scratch, count); err != nil {
				return err
			}
			for _, series := range overlap {
				scratch = append(scratch, series.(*orderedHistoryChunkRow).chunks...)
			}
			sortSelectChunks(scratch)
			selected = scratch
		}
		if err := visit(prom.SelectChunkSeries{Labels: row.Labels(), Chunks: selected}); err != nil {
			return err
		}
		clear(scratch)
		scratch = scratch[:0]
	}
	return errors.Join(ctx.Err(), merged.Err())
}
