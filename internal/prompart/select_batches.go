package prompart

import (
	"context"
	"errors"
	"sync"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

const (
	selectBatchRows  = 512
	selectBatchBytes = 1 << 20
	selectPushPoints = 8 << 10
)

type selectBatchRow struct {
	key   labels.Labels
	end   int
	float bool
}

type selectBatch struct {
	done       sync.WaitGroup
	part       sealedPart
	builder    labels.ScratchBuilder
	input      []selectSourceRow
	accounting queryAccounting
	series     []storage.Series
	rows       []selectBatchRow
	samples    []sample
	floats     []points.Point
	err        error
	ready      chan bool
	consumed   chan struct{}
}

// The caller walks postings once and drains decode batches in source order.
// At most one batch per admitted lane is outstanding, even if an earlier
// batch is slow. Draining and decoding share the reader's existing lane cap.
func (r *Reader) selectLocalBatches(ctx context.Context, parts []sealedPart, lanes int, plan selectPlan, accounting *queryAccounting) ([]storage.Series, error) {
	var cancel context.CancelFunc
	pushed := plan.visitSamples != nil || plan.visitFloats != nil
	// With pushed rows, the caller uses its lane to consume the ordered
	// stream. It must not block producing a later batch itself.
	slots := lanes
	if pushed {
		slots--
	}
	var batches []selectBatch
	defer func() {
		if cancel != nil {
			cancel()
			for i := range batches {
				batches[i].done.Wait()
			}
		}
	}()

	var rows []storage.Series
	var submitted, drained int
	builder := labels.NewScratchBuilder(16)
	drain := func() error {
		b := &batches[drained%slots]
		drained++
		if pushed {
			return b.drainPushed(ctx, plan)
		}
		b.done.Wait()
		if err := ctx.Err(); err != nil {
			return err
		}
		_, hitLimit := errors.AsType[*prom.QueryLimitError](b.err)
		if !hitLimit && accounting.acceptBatch(&b.accounting) {
			rows = append(rows, b.series...)
			b.series = nil
			return b.err
		}
		// A batch starts with fresh counters. If any limit can be crossed,
		// replay with the exact prefix counters to find the first error.
		exact := plan
		exact.rowBatch = b.input
		var err error
		rows, err = b.part.selectRows(ctx, exact, r.caches, accounting, &builder, rows)
		b.series = nil
		if err != nil {
			return err
		}
		return b.err
	}

	var orderedErr error
	launch := func(part *sealedPart, input []selectSourceRow) ([]selectSourceRow, error) {
		if submitted-drained == slots {
			if orderedErr = drain(); orderedErr != nil {
				return nil, orderedErr
			}
		}
		b := &batches[submitted%slots]
		// Sparse readers may reuse the view struct after the callback. Its
		// row storage and data files remain pinned for the whole Select.
		b.part = *part
		recycled := b.input[:0]
		b.input = input
		submitted++
		scan := func() {
			b.scan(ctx, plan, r.caches, accounting.limits, accounting.uniqueRows, accounting.maxChunkBytes)
		}
		switch {
		case pushed:
			if b.ready == nil {
				b.ready = make(chan bool)
				b.consumed = make(chan struct{})
			}
			b.done.Go(scan)
		case submitted%slots == 0:
			scan()
		default:
			b.done.Go(scan)
		}
		return recycled, nil
	}

	var pending, first []selectSourceRow
	var firstPart sealedPart
	var pendingBytes uint64
	submit := func(part *sealedPart) error {
		pendingBytes = 0
		if batches == nil {
			if first == nil {
				firstPart, first, pending = *part, pending, nil
				return nil
			}
			// With only one batch, keep the same serial decode and
			// evaluation. Exact-name postings may leave very few hits
			// after the other matchers and time bounds are applied.
			ctx, cancel = context.WithCancel(ctx)
			batches = make([]selectBatch, slots)
			if _, err := launch(&firstPart, first); err != nil {
				return err
			}
			first = nil
		}
		var err error
		pending, err = launch(part, pending)
		return err
	}

	var readErr error
	for i := range parts {
		readErr = parts[i].visitQueryParts(ctx, plan, func(view *sealedPart) error {
			readErr := view.visitSelectRows(ctx, plan, r.caches, func(ordinal int, run run) error {
				if pending == nil {
					pending = make([]selectSourceRow, 0, 32)
				}
				pending = append(pending, selectSourceRow{ordinal, run})
				pendingBytes += run.Bytes
				if len(pending) == selectBatchRows || pendingBytes >= selectBatchBytes {
					return submit(view)
				}
				return nil
			})
			if orderedErr == nil && len(pending) != 0 {
				if err := submit(view); err != nil {
					return err
				}
			}
			return readErr
		})
		if readErr != nil {
			break
		}
	}
	if orderedErr != nil {
		return nil, orderedErr
	}
	if first != nil {
		plan.rowBatch = first
		var err error
		rows, err = firstPart.selectRows(ctx, plan, r.caches, accounting, &builder, nil)
		if err != nil {
			return nil, err
		}
	}
	for drained < submitted {
		if err := drain(); err != nil {
			return nil, err
		}
	}
	if readErr != nil {
		return nil, readErr
	}
	return rows, ctx.Err()
}

func (b *selectBatch) scan(ctx context.Context, plan selectPlan, caches *readCaches, limits prom.QueryLimits, uniqueRows bool, maxChunkBytes int64) {
	b.accounting = queryAccounting{limits: limits, uniqueRows: uniqueRows, maxChunkBytes: maxChunkBytes}
	plan.rowBatch = b.input
	if plan.visitSamples != nil {
		plan.visitSamples = func(key labels.Labels, samples []sample) bool {
			if len(b.samples)+len(b.floats)+len(samples) > selectPushPoints && len(b.rows) != 0 && !b.publish(ctx, false) {
				return false
			}
			if len(samples) > selectPushPoints {
				b.samples = samples
				b.rows = append(b.rows, selectBatchRow{key: key, end: len(samples)})
				ok := b.publish(ctx, false)
				b.samples = nil
				return ok
			}
			b.samples = append(b.samples, samples...)
			b.rows = append(b.rows, selectBatchRow{key: key, end: len(b.samples)})
			return true
		}
	}
	if plan.visitFloats != nil {
		plan.visitFloats = func(key labels.Labels, floats []points.Point) {
			if len(b.samples)+len(b.floats)+len(floats) > selectPushPoints && len(b.rows) != 0 && !b.publish(ctx, false) {
				return
			}
			if len(floats) > selectPushPoints {
				b.floats = floats
				b.rows = append(b.rows, selectBatchRow{key: key, end: len(floats), float: true})
				b.publish(ctx, false)
				b.floats = nil
				return
			}
			b.floats = append(b.floats, floats...)
			b.rows = append(b.rows, selectBatchRow{key: key, end: len(b.floats), float: true})
		}
	}
	b.series, b.err = b.part.selectRows(ctx, plan, caches, &b.accounting, &b.builder, nil)
	if b.ready != nil {
		b.publish(ctx, true)
	}
}

// Keep the worker's borrowed rows valid until the caller has consumed them.
// A worker fills a small slab ahead of the ordered evaluator and pauses when
// it reaches that bound. Oversized rows borrow their existing decode scratch.
func (b *selectBatch) publish(ctx context.Context, final bool) bool {
	select {
	case b.ready <- final:
	case <-ctx.Done():
		return false
	}
	<-b.consumed
	clear(b.rows)
	if len(b.samples) <= selectPushPoints {
		clear(b.samples)
	}
	b.rows, b.samples, b.floats = b.rows[:0], b.samples[:0], b.floats[:0]
	return true
}

func (b *selectBatch) drainPushed(ctx context.Context, plan selectPlan) error {
	for {
		var final bool
		select {
		case final = <-b.ready:
		case <-ctx.Done():
			return ctx.Err()
		}
		// A delivered buffer belongs to the caller until it acknowledges
		// the handoff, including when evaluation declines or is canceled.
		if err := b.consumePushed(ctx, plan); err != nil {
			return err
		}
		if final {
			b.done.Wait()
			return b.err
		}
	}
}

func (b *selectBatch) consumePushed(ctx context.Context, plan selectPlan) error {
	defer func() { b.consumed <- struct{}{} }()
	// Publish the successful prefix before a scan error. A caller that
	// declines in that prefix wins over a later storage error.
	var samples, floats int
	for _, row := range b.rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		if row.float {
			plan.visitFloats(row.key, b.floats[floats:row.end])
			floats = row.end
		} else {
			if !plan.visitSamples(row.key, b.samples[samples:row.end]) {
				return errStopSelectRows
			}
			samples = row.end
		}
	}
	return nil
}
