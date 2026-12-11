package prompart

import (
	"sort"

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
