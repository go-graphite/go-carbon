package prompart

import "context"

const imageRunSize = 32

func (m *mappedIndex) rowCount() int { return len(m.runs) / imageRunSize }

func (m *mappedIndex) runAt(i int) run {
	b := m.runs[i*imageRunSize:][:imageRunSize]
	return run{
		Offset: imageOrder.Uint64(b), Bytes: imageOrder.Uint64(b[8:]),
		MinMS: int64(imageOrder.Uint64(b[16:])), MaxMS: int64(imageOrder.Uint64(b[24:])),
	}
}

// Bounds are adjacent to the run offset and length. Most candidates outside
// the query window never need those first two fields.
func (m *mappedIndex) runInWindow(i int, window sourceWindow) (run, bool) {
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
		m.rowReader.read(ctx, ranges)
	}
}
