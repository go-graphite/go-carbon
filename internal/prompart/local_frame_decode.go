package prompart

import "runtime"

const (
	minLocalDecodeFrames = 8
	maxLocalDecodeFrames = 32
)

// Local Select already admits decode lanes. A wide miss may use one
// additional worker, with the same process-wide limit as the archive reader.
var localDecodeSlots = make(chan struct{}, 2)

type localFrameBatch struct {
	first uint64
	done  chan struct{}
	raw   [maxLocalDecodeFrames / 2][]byte
}

// Split a contiguous batch on a cache miss. The cursor consumes the first
// half in order while a spare decoder works on the second half. Each result
// still goes through verified when the cursor reaches it. An unread frame
// can neither pollute the cache nor change which error the Select returns.
func (c *partFrameCursor) splitLocalDecode(frame uint64) []byte {
	if frame < c.decodeUntil {
		if batch := c.localDecode; batch != nil && frame >= batch.first {
			<-batch.done
			return batch.raw[frame-batch.first]
		}
		return nil
	}
	if c.localDecode != nil {
		<-c.localDecode.done
		c.localDecode = nil
	}
	end := c.localDecodeEnd(frame)
	c.decodeUntil = end
	if end-frame < minLocalDecodeFrames || runtime.GOMAXPROCS(0) == 1 {
		return nil
	}
	select {
	case localDecodeSlots <- struct{}{}:
	default:
		return nil
	}

	batch := &localFrameBatch{first: frame + (end-frame+1)/2, done: make(chan struct{})}
	c.localDecode = batch
	// Copy only immutable cursor inputs. Each lane borrows its own decoder.
	worker := partFrameCursor{ctx: c.ctx, part: c.part, cache: c.cache, frameShards: c.frameShards}
	go worker.decodeLocalFrames(batch, end)
	return nil
}

// Adjacent requested frames may contain byte gaps between rows. Stop at
// the first unrequested frame instead of guessing at the cost of the gap.
func (c *partFrameCursor) localDecodeEnd(frame uint64) uint64 {
	end := frame + 1
	if c.runEnd > frame*dataBlockSize {
		end = (c.runEnd-1)/dataBlockSize + 1
	}
	limit := frame + maxLocalDecodeFrames
	for _, row := range c.localRows {
		if end >= limit || row.run.Offset/dataBlockSize > end {
			break
		}
		r := row.run
		if r.Offset >= c.part.desc.DataRawBytes || r.Bytes == 0 || r.Bytes > c.part.desc.DataRawBytes-r.Offset {
			break
		}
		end = max(end, (r.Offset+r.Bytes-1)/dataBlockSize+1)
	}
	return min(end, limit)
}

func (c *partFrameCursor) decodeLocalFrames(batch *localFrameBatch, end uint64) {
	defer close(batch.done)
	defer func() { <-localDecodeSlots }()
	defer c.close()
	for frame := batch.first; frame < end; frame++ {
		if c.ctx.Err() != nil {
			return
		}
		key := blockKey{c.part.desc.Files[0].SHA256, frame}
		cache := c.frameCache(key)
		size := min(c.part.desc.DataRawBytes-frame*dataBlockSize, dataBlockSize)
		if !cache.fits(int64(size)) || cache.hasFrame(key) {
			continue
		}
		raw, err := c.readFrame(frame, size, s3FrameResult{}, false, true)
		if err != nil {
			// Let the normal read report a failure at the point of use.
			return
		}
		batch.raw[frame-batch.first] = raw
	}
}

// A speculative worker skips existing cache entries and active fills without
// touching recency. The cursor still performs its normal lookup in order.
func (c *decodedFrameCache) hasFrame(key blockKey) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.entries[key] != nil || c.loading[key] != nil
}
