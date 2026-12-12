package prompart

import (
	"context"
	"slices"
	"sort"

	"github.com/go-graphite/go-carbon/internal/prompart/internal/promcodec"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

// decodeFloatRun borrows the Select cursor's scratch. A mixed or damaged
// source row returns to the ordinary decoder, which reports its exact error.
// Chunk ordering was checked by readRunPlan before any samples were decoded.
func (p *sourceChunkPlan) decodeFloatRun(ctx context.Context, run *sourceRun, dst []points.Point) ([]points.Point, bool) {
	for _, entry := range p.chunks {
		if entry.packedCount == 0 {
			return dst[:0], false
		}
	}
	deleted := run.deleted
	for _, entry := range p.chunks {
		if ctx.Err() != nil {
			return dst[:0], false
		}
		chunk := run.chunks[entry.ordinal]
		start := len(dst)
		dst = slices.Grow(dst, entry.packedCount)
		decoded, ok := decodePackedFloatChunk(entry.payload, dst[start:start+entry.packedCount])
		if !ok || decoded[0].Timestamp != chunk.MinTime || decoded[len(decoded)-1].Timestamp != chunk.MaxTime {
			return dst[:0], false
		}
		if chunk.digest != nil && !verifyFloatXOR(decoded, chunk.digest) {
			return dst[:0], false
		}

		// Avoid copying fully covered chunks already decoded into the row.
		if len(deleted) == 0 && p.windows == nil && p.window.start <= chunk.MinTime && chunk.MaxTime <= p.window.end {
			dst = dst[:start+len(decoded)]
			continue
		}
		first := sort.Search(len(decoded), func(i int) bool { return decoded[i].Timestamp >= p.window.start })
		last := sort.Search(len(decoded), func(i int) bool { return decoded[i].Timestamp > p.window.end })
		clipped := decoded[first:last]
		if p.windows != nil {
			clipped = clipWindows(clipped, *p.windows, floatTimestamp)
		}
		if len(clipped) == 0 || len(deleted) == 0 {
			dst = append(dst, clipped...)
			continue
		}
		for _, point := range clipped {
			var removed bool
			deleted, removed = advanceSourceDeletions(deleted, point.Timestamp)
			if !removed {
				dst = append(dst, point)
			}
		}
	}
	return dst, true
}

func floatTimestamp(point points.Point) int64 { return point.Timestamp }

// Decoders for the individual frames validate timestamp order within the
// frame. Validate the boundaries between them and the declared source count.
func decodePackedFloatChunk(payload []byte, dst []points.Point) ([]points.Point, bool) {
	n := 0
	for len(payload) != 0 {
		kind, frame, rest, err := runFrame(payload)
		if err != nil || kind != floatFrame {
			return nil, false
		}
		count, err := promcodec.SampleCount(frame)
		if err != nil || count > len(dst)-n {
			return nil, false
		}
		decoded, err := promcodec.DecodeInto(frame, dst[n:])
		if err != nil || n != 0 && dst[n-1].Timestamp >= decoded[0].Timestamp {
			return nil, false
		}
		n += count
		payload = rest
	}
	return dst, n == len(dst)
}

func verifyFloatXOR(points []points.Point, digest []byte) bool {
	chunk := chunkenc.NewXORChunk()
	app, err := chunk.Appender()
	if err != nil {
		return false
	}
	for _, point := range points {
		app.Append(0, point.Timestamp, point.Value)
	}
	return matchesSourceDigest(chunkenc.EncXOR, chunk.Bytes(), digest)
}
