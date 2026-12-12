package prompart

import "context"

const imageRunSize = 32

func (m *mappedIndex) rowCount() int {
	if m.packedRuns.count != 0 {
		return m.packedRuns.count
	}
	return len(m.runs) / imageRunSize
}

func (m *mappedIndex) runAt(i int) run {
	if m.packedRuns.count != 0 {
		group, entry, boundsWidth, offsetWidth := m.packedRuns.entry(i)
		first, last := m.packedRuns.bounds(entry, boundsWidth)
		offset, length := m.packedRuns.rawRange(i, group, entry, boundsWidth, offsetWidth)
		return run{Offset: offset, Bytes: length, MinMS: first, MaxMS: last}
	}
	b := m.runs[i*imageRunSize:][:imageRunSize]
	return run{
		Offset: imageOrder.Uint64(b), Bytes: imageOrder.Uint64(b[8:]),
		MinMS: int64(imageOrder.Uint64(b[16:])), MaxMS: int64(imageOrder.Uint64(b[24:])),
	}
}

// Bounds are adjacent to the run offset and length. Most candidates outside
// the query window never need those first two fields.
func (m *mappedIndex) runInWindow(i int, window sourceWindow) (run, bool) {
	if m.packedRuns.count != 0 {
		group, entry, boundsWidth, offsetWidth := m.packedRuns.entry(i)
		first, last := m.packedRuns.bounds(entry, boundsWidth)
		if !window.overlaps(first, last) {
			return run{}, false
		}
		offset, length := m.packedRuns.rawRange(i, group, entry, boundsWidth, offsetWidth)
		return run{Offset: offset, Bytes: length, MinMS: first, MaxMS: last}, true
	}
	b := m.runs[i*imageRunSize:][:imageRunSize]
	first, last := int64(imageOrder.Uint64(b[16:])), int64(imageOrder.Uint64(b[24:]))
	if !window.overlaps(first, last) {
		return run{}, false
	}
	return run{
		Offset: imageOrder.Uint64(b), Bytes: imageOrder.Uint64(b[8:]),
		MinMS: first, MaxMS: last,
	}, true
}

func (m *mappedIndex) prefetchRowRecords(ctx context.Context, ranges []rowRange) {
	if m != nil && m.rowReader != nil {
		m.rowReader.read(ctx, ranges, &m.packedRuns)
	}
}
