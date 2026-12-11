package prompart

const s3BatchRows = 128

type s3SelectRow struct {
	ordinal int
	run     run
}

// Keep the existing ordered row visitor and accounting. Prepare only enough
// frame reads for the next small batch, then consume errors in row order.
func (c *partFrameCursor) prefetchRows(rows []s3SelectRow) {
	clear(c.prefetched)
	if c.prefetched == nil {
		c.prefetched = make(map[uint64]s3FrameResult)
	}
	var ids [s3BatchFrames]uint64
	var count, selected int
	var next uint64
	for _, row := range rows {
		if row.run.Bytes == 0 {
			continue
		}
		first := row.run.Offset / dataBlockSize
		end := (row.run.Offset+row.run.Bytes-1)/dataBlockSize + 1
		for id := max(next, first); id < end && selected < len(ids); id++ {
			if c.raw != nil && c.frame == id {
				continue
			}
			selected++
			if c.cache != nil {
				if raw, ok := c.cache.get(blockKey{c.part.desc.Files[0].SHA256, id}); ok {
					c.prefetched[id] = s3FrameResult{raw: raw}
					continue
				}
			}
			ids[count] = id
			count++
		}
		next = max(next, end)
		if selected == len(ids) {
			break
		}
	}
	if count != 0 {
		object := c.part.s3Data.frameObject(c.part.frames)
		for i, result := range object.readFrames(c.ctx, c.s3Reads, ids[:count]) {
			c.prefetched[ids[i]] = result
		}
	}
}
