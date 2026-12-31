package downsize

import "sort"

const (
	redoBlockSize      = 4096
	redoMaxRangeBlocks = 1024
)

// Keys identify backend requests, but invalidation is by catalog ordinal. Store
// sorted key ranges in ordinal blocks so neither unrelated keys nor distant
// fragments of the same key are traversed for a dirty batch. The journal keeps
// the original unsplit ranges.
type syncRedoHistory struct {
	blocks map[int64]map[uint64][]syncRedoRange
	wide   map[uint64][]syncRedoRange
}

func (h *syncRedoHistory) add(key uint64, span syncRedoRange) {
	h.update(key, span, redoMerge)
}

// Replay has already normalized the key. Its pieces arrive in order, even
// after clipping to block boundaries, so no additional merge is needed.
func (h *syncRedoHistory) load(key uint64, ranges []syncRedoRange) {
	for _, span := range ranges {
		h.update(key, span, func(r []syncRedoRange, piece syncRedoRange) []syncRedoRange {
			return append(r, piece)
		})
	}
}

func (h *syncRedoHistory) update(key uint64, span syncRedoRange, insert func([]syncRedoRange, syncRedoRange) []syncRedoRange) {
	first, last := span.First/redoBlockSize, span.Last/redoBlockSize
	// Normal receipts cover at most a verification batch. Keep exceptionally
	// wide legacy ranges compact even if they span the entire int64 domain.
	if last-first >= redoMaxRangeBlocks {
		if h.wide == nil {
			h.wide = make(map[uint64][]syncRedoRange)
		}
		h.wide[key] = insert(h.wide[key], span)
		return
	}
	if h.blocks == nil {
		h.blocks = make(map[int64]map[uint64][]syncRedoRange)
	}
	for block := first; block <= last; block++ {
		ranges := h.blocks[block]
		if ranges == nil {
			ranges = make(map[uint64][]syncRedoRange)
			h.blocks[block] = ranges
		}
		start := block * redoBlockSize
		part := syncRedoRange{max(span.First, start), min(span.Last, start+(redoBlockSize-1))}
		ranges[key] = insert(ranges[key], part)
	}
}

func (h *syncRedoHistory) contains(key uint64, id int64) bool {
	return redoContains(h.blocks[id/redoBlockSize][key], id) || redoContains(h.wide[key], id)
}

func (h *syncRedoHistory) invalidate(ids []int64) {
	invalidateRedoRanges(h.wide, ids)
	for len(ids) != 0 {
		block := ids[0] / redoBlockSize
		end := sort.Search(len(ids), func(i int) bool { return ids[i]/redoBlockSize > block })
		if ranges := h.blocks[block]; ranges != nil {
			invalidateRedoRanges(ranges, ids[:end])
			if len(ranges) == 0 {
				delete(h.blocks, block)
			}
		}
		ids = ids[end:]
	}
}

func invalidateRedoRanges(ranges map[uint64][]syncRedoRange, ids []int64) {
	for key, before := range ranges {
		after := redoWithout(before, ids)
		if len(after) == 0 {
			delete(ranges, key)
		} else if &after[0] != &before[0] {
			ranges[key] = after
		}
	}
}
