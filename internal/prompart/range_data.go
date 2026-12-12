package prompart

import (
	"sort"

	"github.com/go-graphite/go-carbon/prom"
)

// clipReadWindows reuses decoded samples in timestamp order. Move whole
// intervals at once, keeping the original float and histogram representations.
func clipReadWindows(points []sample, windows prom.ReadWindows) []sample {
	kept := clipWindows(points, windows, func(point sample) int64 { return point.Timestamp })
	clear(points[len(kept):])
	return kept
}

func clipWindows[T any](points []T, windows prom.ReadWindows, timestamp func(T) int64) []T {
	remaining := points
	kept := points[:0]
	for len(remaining) != 0 {
		start, end, ok := windows.Next(timestamp(remaining[0]), timestamp(remaining[len(remaining)-1]))
		if !ok {
			break
		}
		first := sort.Search(len(remaining), func(i int) bool { return timestamp(remaining[i]) >= start })
		remaining = remaining[first:]
		last := sort.Search(len(remaining), func(i int) bool { return timestamp(remaining[i]) > end })
		kept = append(kept, remaining[:last]...)
		remaining = remaining[last:]
	}
	return kept
}
