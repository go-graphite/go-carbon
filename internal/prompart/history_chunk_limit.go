package prompart

import (
	"context"
	"errors"
	"slices"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/mimirblocks"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

// The store-gateway reserves chunks for a batch of merged series before
// sending any chunks from it. The wire message may split that batch further.
const historyGatewayBatchSeries = 5000

type historyChunkIndexKey struct{}

// WithHistoryChunkLimitIndex enables the store-gateway diagnostic on Select.
func WithHistoryChunkLimitIndex(ctx context.Context) context.Context {
	return context.WithValue(ctx, historyChunkIndexKey{}, true)
}

// HistoryChunkLimitError identifies the first series of a rejected chunk batch.
type HistoryChunkLimitError struct {
	*prom.QueryLimitError
	SeriesIndex int
}

func (e *HistoryChunkLimitError) Unwrap() error { return e.QueryLimitError }

type historyChunkSeries struct {
	labels labels.Labels
	chunks int64
}

func (r *HistoryReader) visitLimitedSelectBlocks(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits, visit func(selectPlan, []*mimirblocks.Block) error) error {
	return r.visitSelectBlocks(ctx, req, func(plan selectPlan, blocks []*mimirblocks.Block) error {
		err := visit(plan, blocks)
		if err == nil || plan.labelsOnly || ctx.Value(historyChunkIndexKey{}) == nil {
			return err
		}
		var limit *prom.QueryLimitError
		if !errors.As(err, &limit) || limit.Reason != prom.FetchedChunksLimit {
			return err
		}
		return historyChunkRejection(ctx, blocks, plan, limits.MaxFetchedSeries, limit)
	})
}

// The first scan stops in block order. Re-read only metadata from the same
// snapshot so the diagnostic uses the order of the merged gateway stream.
func historyChunkRejection(ctx context.Context, blocks []*mimirblocks.Block, plan selectPlan, seriesLimit int64, limit *prom.QueryLimitError) error {
	tally := newHistoryChunkTally(seriesLimit, limit.Limit)
	err := mimirblocks.VisitOpenBlocks(ctx, blocks, plan.window.start, plan.window.end, func(block *mimirblocks.Block) error {
		var blockSeries, blockChunks int64
		err := block.Visit(ctx, plan.matchers, true, func(key labels.Labels, metas []chunks.Meta, deleted tombstones.Intervals) error {
			blockSeries++
			count := historyChunkCount(plan.window, metas, deleted)
			blockChunks += count
			tally.add(key, count)
			return nil
		})
		// The labels phase can cache chunk refs for a block with only one
		// postings batch. More than one batch of matched rows rules out that case.
		if blockSeries <= historyGatewayBatchSeries {
			tally.labelPhaseChunks += blockChunks
		}
		return err
	})
	if err != nil {
		return limit
	}
	return tally.rejection(limit)
}

type historyChunkTally struct {
	seriesLimit      int64
	maxRows          int64
	rows             map[string]int
	series           []historyChunkSeries
	key              []byte
	labelPhaseChunks int64
	tooManyRows      bool
}

func newHistoryChunkTally(seriesLimit, chunkLimit int64) historyChunkTally {
	maxRows := seriesLimit
	if maxRows == 0 {
		maxRows = chunkLimit
	}
	return historyChunkTally{
		seriesLimit: seriesLimit,
		maxRows:     maxRows,
		rows:        make(map[string]int),
	}
}

func (t *historyChunkTally) add(key labels.Labels, count int64) {
	if count == 0 || t.tooManyRows {
		return
	}
	t.key = key.Bytes(t.key[:0])
	if pos, ok := t.rows[string(t.key)]; ok {
		t.series[pos].chunks += count
		return
	}
	if int64(len(t.series)) == t.maxRows {
		t.tooManyRows = true
		t.rows = nil
		t.series = nil
		return
	}
	t.rows[string(t.key)] = len(t.series)
	t.series = append(t.series, historyChunkSeries{labels: key, chunks: count})
}

func (t *historyChunkTally) rejection(limit *prom.QueryLimitError) error {
	if t.labelPhaseChunks > limit.Limit {
		return limit
	}
	if t.tooManyRows {
		if t.seriesLimit > 0 {
			return &prom.QueryLimitError{Reason: prom.FetchedSeriesLimit, Limit: t.seriesLimit}
		}
		return limit
	}
	slices.SortFunc(t.series, func(a, b historyChunkSeries) int {
		return labels.Compare(a.labels, b.labels)
	})
	var sentChunks int64
	for i, row := range t.series {
		if row.chunks > limit.Limit-sentChunks {
			return &HistoryChunkLimitError{
				QueryLimitError: limit,
				SeriesIndex:     i - i%historyGatewayBatchSeries,
			}
		}
		sentChunks += row.chunks
	}
	return limit
}

func historyChunkCount(window sourceWindow, metas []chunks.Meta, deleted tombstones.Intervals) int64 {
	var count int64
	for _, meta := range metas {
		if window.includes(meta, deleted) {
			count++
		}
	}
	return count
}
