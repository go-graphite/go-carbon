package prompart

import (
	"context"
	"math"
	"math/bits"
	"os"
)

// Like GCPMAP06, a group gives each symbol column a local base and a
// bit-packed delta. Sealed rows are unique and already ordered by tuple, so
// the row ordinal also identifies the group and slot. The group ends occupy
// the old tuple-ends section and no per-row tuple reference is needed.
const (
	imageTupleGroupRows   = 32
	imageTupleGroupPairs  = 64
	imageTupleColumnSize  = 7 // uint32 base, uint16 bit offset, byte width
	imageTupleVariedCount = 128
	imageTupleRawGroup    = 255
	imageTupleGroupHeader = 3 // pair count and flags, uint16 row stride in bits
	imageTuplePadding     = 7 // permit an eight-byte read of the final delta
)

func buildImageTupleGroups(ctx context.Context, root *os.Root, q *queryIndex, data, ends *imageSection) (bool, error) {
	rows := len(q.offsets) - 1
	var buf []byte
	var entry [4]byte
	for start := 0; start < rows; start += imageTupleGroupRows {
		if start%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		end := min(start+imageTupleGroupRows, rows)
		buf = appendImageTupleGroup(buf[:0], q, start, end)
		// The existing dense format remains available for exceptionally large
		// metadata sections and for parts where grouping would cost more.
		if uint64(data.size)+uint64(len(buf)) > uint64(imageChunkEndMask) {
			return false, nil
		}
		if err := data.append(root, buf); err != nil {
			return false, err
		}
		imageOrder.PutUint32(entry[:], data.size)
		if err := ends.append(root, entry[:]); err != nil {
			return false, err
		}
	}
	return uint64(data.size)+uint64(ends.size) < uint64(len(q.pairs))*3+uint64(rows)*4, ctx.Err()
}

func appendImageTupleGroup(buf []byte, q *queryIndex, start, end int) []byte {
	first := q.offsets[start+1] - q.offsets[start]
	maxIDs, varied := first, false
	for i := start + 1; i < end; i++ {
		n := q.offsets[i+1] - q.offsets[i]
		maxIDs = max(maxIDs, n)
		varied = varied || n != first
	}
	n := end - start
	rawSize := 1 + 4*n + int(q.offsets[end]-q.offsets[start])*3
	if maxIDs > 2*imageTupleGroupPairs {
		return appendRawImageTupleGroup(buf, q, start, end)
	}
	var columns [2 * imageTupleGroupPairs]struct {
		base, high uint32
		width      int
	}
	for i := range columns[:maxIDs] {
		columns[i].base = math.MaxUint32
	}
	for row := start; row < end; row++ {
		for i, id := range q.labelPairs(row) {
			column := &columns[i]
			column.base = min(column.base, id)
			column.high = max(column.high, id)
		}
	}
	stride := 0
	for i := range columns[:maxIDs] {
		column := &columns[i]
		column.width = bits.Len32(column.high - column.base)
		stride += column.width
	}
	size := imageTupleGroupHeader + int(maxIDs)*imageTupleColumnSize + (n*stride+7)/8 + imageTuplePadding
	if varied {
		size += n
	}
	if size >= rawSize {
		return appendRawImageTupleGroup(buf, q, start, end)
	}
	tag := byte(maxIDs / 2)
	if varied {
		tag |= imageTupleVariedCount
	}
	buf = imageOrder.AppendUint16(append(buf, tag), uint16(stride))
	if varied {
		for i := start; i < end; i++ {
			buf = append(buf, byte((q.offsets[i+1]-q.offsets[i])/2))
		}
	}
	bitOffset := 0
	for _, column := range columns[:maxIDs] {
		buf = imageOrder.AppendUint32(buf, column.base)
		buf = append(imageOrder.AppendUint16(buf, uint16(bitOffset)), byte(column.width))
		bitOffset += column.width
	}
	var word uint64
	var pending int
	for i := start; i < end; i++ {
		ids := q.labelPairs(i)
		for j, column := range columns[:maxIDs] {
			if j < len(ids) {
				word |= uint64(ids[j]-column.base) << pending
			}
			pending += column.width
			for pending >= 8 {
				buf = append(buf, byte(word))
				word >>= 8
				pending -= 8
			}
		}
	}
	if pending != 0 {
		buf = append(buf, byte(word))
	}
	return append(buf, make([]byte, imageTuplePadding)...)
}

func appendRawImageTupleGroup(buf []byte, q *queryIndex, start, end int) []byte {
	buf = append(buf, imageTupleRawGroup)
	base := q.offsets[start]
	for row := start; row < end; row++ {
		buf = imageOrder.AppendUint32(buf, (q.offsets[row+1]-base)*3)
	}
	for _, id := range q.pairs[base:q.offsets[end]] {
		buf = append(buf, byte(id), byte(id>>8), byte(id>>16))
	}
	return buf
}

func (m *mappedIndex) groupedTuple(row int) imageTuple {
	group, slot := row/imageTupleGroupRows, row%imageTupleGroupRows
	data := sectionRecord(m.tupleEnds, m.tupleIDs, group, math.MaxUint32)
	n := min(m.rowCount()-group*imageTupleGroupRows, imageTupleGroupRows)
	tag := data[0]
	if tag == imageTupleRawGroup {
		raw := sectionRecord(data[1:1+4*n], data[1+4*n:], slot, math.MaxUint32)
		return imageTuple{data: raw, count: len(raw) / 6, idBytes: 3}
	}
	columns := int(tag &^ imageTupleVariedCount)
	count := columns
	stride := int(imageOrder.Uint16(data[1:]))
	data = data[imageTupleGroupHeader:]
	if tag&imageTupleVariedCount != 0 {
		count, data = int(data[slot]), data[n:]
	}
	header := 2 * columns * imageTupleColumnSize
	return imageTuple{data: data[header:], columns: data[:header], count: count, startBit: slot * stride, idBytes: 3}
}

func (m *mappedIndex) validTupleLayout(ctx context.Context) bool {
	rows := m.rowCount()
	count := rows
	if m.groupedTuples {
		count = (rows + imageTupleGroupRows - 1) / imageTupleGroupRows
	}
	if len(m.tupleEnds)/4 != count {
		return false
	}
	var start uint32
	for i := range count {
		if i%4096 == 0 && ctx.Err() != nil {
			return false
		}
		end := imageOrder.Uint32(m.tupleEnds[4*i:])
		if end < start || uint64(end) > uint64(len(m.tupleIDs)) {
			return false
		}
		if m.groupedTuples {
			n := min(rows-i*imageTupleGroupRows, imageTupleGroupRows)
			if !validImageTupleGroup(m.tupleIDs[start:end], n) {
				return false
			}
		} else if !validRawImageTuple(start, end, 2*m.tupleIDBytes) {
			return false
		}
		start = end
	}
	return uint64(start) == uint64(len(m.tupleIDs))
}

func validRawImageTuple(start, end uint32, pairBytes int) bool {
	return end >= start && (end-start)%uint32(pairBytes) == 0 &&
		end-start <= uint32(maxTupleImagePairs*pairBytes)
}

func validImageTupleGroup(data []byte, n int) bool {
	if len(data) == 0 {
		return false
	}
	tag := data[0]
	if tag == imageTupleRawGroup {
		header := 1 + n*4
		if len(data) < header {
			return false
		}
		var prev uint32
		for i := range n {
			end := imageOrder.Uint32(data[1+4*i:])
			if !validRawImageTuple(prev, end, 6) {
				return false
			}
			prev = end
		}
		return uint64(prev) == uint64(len(data)-header)
	}
	width := int(tag &^ imageTupleVariedCount)
	header := imageTupleGroupHeader
	if tag&imageTupleVariedCount != 0 {
		header += n
	}
	if width > imageTupleGroupPairs || len(data) < header+2*width*imageTupleColumnSize {
		return false
	}
	for _, count := range data[imageTupleGroupHeader:header] {
		if int(count) > width {
			return false
		}
	}
	stride := int(imageOrder.Uint16(data[1:]))
	var offset int
	for i := range 2 * width {
		column := data[header+i*imageTupleColumnSize:]
		base, bit, delta := imageOrder.Uint32(column), int(imageOrder.Uint16(column[4:])), int(column[6])
		if base >= 1<<24 || bit != offset || delta > 24 {
			return false
		}
		offset += delta
	}
	return stride == offset && len(data) == header+2*width*imageTupleColumnSize+(n*stride+7)/8+imageTuplePadding
}
