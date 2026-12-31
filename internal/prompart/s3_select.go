package prompart

import (
	"context"
	"errors"
	"sync"
)

const (
	s3BatchRows       = 128
	s3LookaheadParts  = 4
	s3LookaheadRanges = 128
	s3LookaheadBytes  = 8 << 20
)

// Keep the existing ordered row visitor and accounting. Prepare only enough
// frame reads for the next small batch, then consume errors in row order.
func (c *partFrameCursor) prefetchRows(rows []selectSourceRow) {
	clear(c.prefetched)
	if c.prefetched == nil {
		c.prefetched = make(map[uint64]s3FrameResult)
	}
	var ids [s3BatchFrames]uint64
	var count int
	for _, id := range c.batchFrameIDs(rows, &ids) {
		if c.cache != nil {
			if raw, ok := c.cache.get(blockKey{c.part.desc.Files[0].SHA256, id}); ok {
				c.prefetched[id] = s3FrameResult{raw: raw}
				continue
			}
		}
		ids[count] = id
		count++
	}
	if count != 0 {
		object := c.part.s3Data.frameObject(c.part.frames)
		for i, result := range object.readFrames(c.ctx, c.s3Reads, ids[:count]) {
			c.prefetched[ids[i]] = result
		}
	}
}

// The first row batch of a seal uses these same frame IDs whether it is
// fetched ahead or by the ordered cursor.
func (c *partFrameCursor) batchFrameIDs(rows []selectSourceRow, ids *[s3BatchFrames]uint64) []uint64 {
	var count int
	var next uint64
	for _, row := range rows {
		if row.run.Bytes == 0 {
			continue
		}
		first := row.run.Offset / dataBlockSize
		end := (row.run.Offset+row.run.Bytes-1)/dataBlockSize + 1
		for id := max(next, first); id < end && count < len(ids); id++ {
			if c.raw != nil && c.frame == id {
				continue
			}
			ids[count] = id
			count++
		}
		next = max(next, end)
		if count == len(ids) {
			break
		}
	}
	return ids[:count]
}

type s3SelectBatch struct {
	block    int
	rows     []selectSourceRow
	complete bool
	ranges   int
	bytes    int64
	ready    chan struct{}
	frames   map[uint64]s3FrameResult
}

func (b *s3SelectBatch) size(part *sealedPart) {
	cursor := partFrameCursor{part: part}
	var ids [s3BatchFrames]uint64
	frames := cursor.batchFrameIDs(b.rows, &ids)
	b.ranges = len(frames) // Every selected frame could need its own GET.
	object := part.s3Data.frameObject(part.frames)
	var end int64
	for i, id := range frames {
		frame := object.frame(id)
		// Allow for a decoded cache hit and any gaps retained by coalescing.
		b.bytes += max(frame.end-frame.offset, dataBlockSize)
		if gap := frame.offset - end; i > 0 && gap <= s3RangeGap {
			b.bytes += gap
		}
		end = frame.end
	}
}

// A pinned Select admits a rolling window of first row batches. Only frame
// reads run ahead. The block visitor still owns decoding, errors and charges.
type s3SealLookahead struct {
	ctx          context.Context
	cancel       context.CancelFunc
	workers      sync.WaitGroup
	queue        []*s3SelectBatch
	next, ranges int
	bytes        int64
}

func (a *s3SealLookahead) close() {
	a.cancel()
	a.workers.Wait()
	clear(a.queue)
	a.queue = nil
	a.ranges, a.bytes = 0, 0
}

func (a *s3SealLookahead) batch(i int, blocks []sealedBlock, plan selectPlan, caches *readCaches) *s3SelectBatch {
	for a.ctx.Err() == nil && a.next < len(blocks) && len(a.queue) < min(cap(plan.s3Reads), s3LookaheadParts) {
		block := blocks[a.next]
		if !plan.matchesBlock(block) || len(block.parts) != 1 {
			a.next++
			continue
		}
		part := &block.parts[0]
		if part.s3Data == nil || part.desc.Group != intakeGroup || part.sparse != nil || part.floatLazy != nil {
			a.next++
			continue
		}
		batch := &s3SelectBatch{block: a.next}
		err := part.visitSelectRows(a.ctx, plan, caches, func(ordinal int, row run) error {
			batch.rows = append(batch.rows, selectSourceRow{ordinal, row})
			if len(batch.rows) == s3BatchRows {
				return errStopSelectRows
			}
			return nil
		})
		if err != nil && !errors.Is(err, errStopSelectRows) {
			// Let the ordinary visitor reach and report this error in order.
			a.next++
			continue
		}
		batch.complete = err == nil
		batch.size(part)
		if batch.bytes > s3LookaheadBytes {
			a.next++
			continue
		}
		if batch.ranges+a.ranges > s3LookaheadRanges || batch.bytes+a.bytes > s3LookaheadBytes {
			break
		}
		a.next++
		a.ranges += batch.ranges
		a.bytes += batch.bytes
		a.queue = append(a.queue, batch)
		if batch.ranges == 0 {
			continue
		}
		batch.ready = make(chan struct{})
		a.workers.Go(func() {
			defer close(batch.ready)
			cursor := partFrameCursor{ctx: a.ctx, part: part, s3Reads: plan.s3Reads}
			if caches != nil {
				cursor.cache = &caches.blocks
			}
			cursor.prefetchRows(batch.rows)
			batch.frames = cursor.prefetched
		})
	}
	if len(a.queue) == 0 || a.queue[0].block != i {
		return nil
	}
	batch := a.queue[0]
	if batch.ready != nil {
		<-batch.ready
	}
	copy(a.queue, a.queue[1:])
	a.queue[len(a.queue)-1] = nil
	a.queue = a.queue[:len(a.queue)-1]
	a.ranges -= batch.ranges
	a.bytes -= batch.bytes
	return batch
}
