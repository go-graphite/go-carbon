package prompart

import (
	"sort"

	"github.com/go-graphite/go-carbon/prom"
)

// clipReadWindows reuses decoded samples in timestamp order. Move whole
// intervals at once, keeping the original float and histogram representations.
func clipReadWindows(points []sample, windows prom.ReadWindows) []sample {
	remaining := points
	kept := points[:0]
	for len(remaining) != 0 {
		start, end, ok := windows.Next(remaining[0].Timestamp, remaining[len(remaining)-1].Timestamp)
		if !ok {
			break
		}
		first := sort.Search(len(remaining), func(i int) bool { return remaining[i].Timestamp >= start })
		remaining = remaining[first:]
		last := sort.Search(len(remaining), func(i int) bool { return remaining[i].Timestamp > end })
		kept = append(kept, remaining[:last]...)
		remaining = remaining[last:]
	}
	clear(points[len(kept):])
	return kept
}
