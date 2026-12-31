package prompart

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

const minParallelSelectRows = 1024
const maxParallelPushedRangeMS = uint64(6 * time.Hour / time.Millisecond)

type selectWorkers struct {
	max    int
	active atomic.Int64
	extra  atomic.Int64
}

// The request goroutine is a lane too. Admit spare lanes without waiting,
// leaving room for other active selects and sharing one cap across the reader.
func (w *selectWorkers) acquire(parts int) int {
	procs := int64(runtime.GOMAXPROCS(0))
	limit := int64(w.max)
	for {
		active := max(1, w.active.Load())
		extra := w.extra.Load()
		lanes := min(int64(parts), limit-extra, procs/active, procs-active-extra+1)
		if lanes <= 1 {
			return 1
		}
		if w.extra.CompareAndSwap(extra, extra+lanes-1) {
			return int(lanes)
		}
	}
}

func (w *selectWorkers) release(lanes int) {
	w.extra.Add(-int64(lanes - 1))
}

type selectPartResult struct {
	rows []storage.Series
	err  error
}

// Assign source ordinals in order and publish in that same order. Once a
// lane fails, earlier ordinals have already been assigned and can still
// report an earlier error. Wait for every lane before releasing the snapshot.
func scanSelectParts(ctx context.Context, count, lanes int, scan func(int, *labels.ScratchBuilder) ([]storage.Series, error)) ([]storage.Series, error) {
	results := make([]selectPartResult, count)
	var next atomic.Int64
	var failed atomic.Bool
	var group sync.WaitGroup
	work := func() {
		builder := labels.NewScratchBuilder(16)
		for ctx.Err() == nil && !failed.Load() {
			i := next.Add(1) - 1
			if i >= int64(count) {
				return
			}
			rows, err := scan(int(i), &builder)
			results[i] = selectPartResult{rows, err}
			if err != nil {
				failed.Store(true)
			}
		}
	}
	for range lanes - 1 {
		group.Go(work)
	}
	work()
	group.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var size int
	for _, result := range results {
		if result.err != nil {
			return nil, result.err
		}
		size += len(result.rows)
	}
	if size == 0 {
		return nil, nil
	}
	out := make([]storage.Series, 0, size)
	for _, result := range results {
		out = append(out, result.rows...)
	}
	return out, nil
}

func (r *Reader) selectBlock(ctx context.Context, block *sealedBlock, plan selectPlan, accounting *queryAccounting) ([]storage.Series, error) {
	parts := block.parts
	if r.workers.max > 1 {
		r.workers.active.Add(1)
		defer r.workers.active.Add(-1)
	}
	unlimited := accounting.limits == (prom.QueryLimits{}) && accounting.maxChunkBytes == 0
	bounds := block.manifest.SourceBounds
	// Long pushed ranges can spend most of their time handing off decoded
	// samples. Stream them in the caller, including a complete source block.
	longPushedRange := plan.visitSamples != nil && plan.visitFloats == nil &&
		(uint64(plan.window.end)-uint64(plan.window.start) >= maxParallelPushedRangeMS ||
			plan.window.start <= bounds.MinTime && plan.window.end >= bounds.MaxTime-1)
	if r.s3QueryWorkers != 1 && r.workers.max > 1 && hasParallelSelectWork(parts, plan) {
		// Local parts can share spare lanes even when all hits are in one
		// part. Leave cross-block series deduplication and S3 scans on
		// their existing paths.
		if block.manifestPin == (v2part.Digest{}) && !plan.labelsOnly && !longPushedRange && (accounting.uniqueRows || accounting.limits.MaxFetchedSeries == 0) {
			lanes := r.workers.acquire(r.workers.max)
			if lanes > 1 {
				defer r.workers.release(lanes)
				return r.selectLocalBatches(ctx, parts, lanes, plan, accounting)
			}
		} else if unlimited && plan.visitSamples == nil && plan.visitFloats == nil {
			lanes := r.workers.acquire(len(parts))
			if lanes > 1 {
				defer r.workers.release(lanes)
				return scanSelectParts(ctx, len(parts), lanes, func(i int, builder *labels.ScratchBuilder) ([]storage.Series, error) {
					var local queryAccounting
					return r.selectPart(ctx, &parts[i], plan, &local, builder, nil)
				})
			}
		}
	}
	var rows []storage.Series
	builder := labels.NewScratchBuilder(16)
	for i := range parts {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var err error
		rows, err = r.selectPart(ctx, &parts[i], plan, accounting, &builder, rows)
		if err != nil {
			return nil, err
		}
	}
	return rows, nil
}

func (r *Reader) selectPart(ctx context.Context, part *sealedPart, plan selectPlan, accounting *queryAccounting, builder *labels.ScratchBuilder, rows []storage.Series) ([]storage.Series, error) {
	err := part.visitQueryParts(ctx, plan, func(view *sealedPart) error {
		var err error
		rows, err = view.selectRows(ctx, plan, r.caches, accounting, builder, rows)
		return err
	})
	return rows, err
}

func hasParallelSelectWork(parts []sealedPart, plan selectPlan) bool {
	metric := metricMatcher(plan.matchers)
	var rows uint64
	for i := range parts {
		part := &parts[i]
		switch {
		case !exactMetric(metric):
			rows += part.desc.SourceRows
		case part.sparse != nil:
			for _, span := range part.sparse.directory.postings[metric.Value] {
				rows += uint64(span.rows)
				if rows >= minParallelSelectRows {
					return true
				}
			}
		case part.mapped != nil:
			for data := part.mapped.metricEquality(metric.Value); len(data) != 0; data = data[rowRangeBytes:] {
				span := imagePosting(data)
				rows += uint64(span.end - span.start)
				if rows >= minParallelSelectRows {
					return true
				}
			}
		default:
			rows += part.desc.SourceRows
		}
		if rows >= minParallelSelectRows {
			return true
		}
	}
	return false
}
