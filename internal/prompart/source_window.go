package prompart

import (
	"context"
	"fmt"
	"sort"

	"github.com/go-graphite/go-carbon/prom"

	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

type sourceWindow struct {
	start, end int64
}

func (w sourceWindow) overlaps(minTime, maxTime int64) bool {
	return minTime <= w.end && maxTime >= w.start
}

func (w sourceWindow) includes(chunk chunks.Meta, deleted tombstones.Intervals) bool {
	return w.overlaps(chunk.MinTime, chunk.MaxTime) &&
		!(tombstones.Interval{Mint: chunk.MinTime, Maxt: chunk.MaxTime}).IsSubrange(deleted)
}

func (w sourceWindow) countChunks(r sourceRun) int64 {
	// Even a chunk spanning a window with no samples in it needs an empty
	// iterator, so the series occupies its place in the merge heap.
	var count int64
	for _, chunk := range r.chunks {
		if w.includes(chunk.Meta, r.deleted) {
			count++
		}
	}
	return count
}

func (w sourceWindow) samples(points []sample) []sample {
	first := sort.Search(len(points), func(i int) bool { return points[i].Timestamp >= w.start })
	last := sort.Search(len(points), func(i int) bool { return points[i].Timestamp > w.end })
	return points[first:last]
}

type plannedSourceChunk struct {
	ordinal     int
	encoding    chunkenc.Encoding
	packedCount int
	payload     []byte
}

type sourceChunkPlan struct {
	window  sourceWindow
	windows *prom.ReadWindows
	chunks  []plannedSourceChunk
}

func (p *sourceChunkPlan) includes(chunk chunks.Meta, deleted tombstones.Intervals) bool {
	return p.window.includes(chunk, deleted) &&
		(p.windows == nil || p.windows.Overlaps(chunk.MinTime, chunk.MaxTime))
}

// load materializes only the live chunks after the metadata-based limits
// have accepted the row. The original source order and tombstones are kept.
func (p *sourceChunkPlan) load(ctx context.Context, decoder *sourceChunkReader, run *sourceRun) error {
	selected := run.chunks[:0]
	for _, entry := range p.chunks {
		if err := ctx.Err(); err != nil {
			return err
		}
		chunk := run.chunks[entry.ordinal]
		payload, err := decoder.readPayload(entry.encoding, entry.packedCount, entry.payload, chunk.digest)
		if err != nil {
			return fmt.Errorf("source chunk %d: %w", chunk.Ref, err)
		}
		chunk.Chunk = payload
		selected = append(selected, chunk)
	}
	clear(run.chunks[len(selected):])
	run.chunks = selected
	return nil
}
