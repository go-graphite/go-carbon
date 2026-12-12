package prompart

import (
	"context"
	"math/bits"
	"os"
	"slices"
)

const (
	imageRestartRows  = 32
	imageRunGroupSize = 14 // Base offset (8), payload start (4), and two field widths.
	imageDayMS        = 24 * 60 * 60 * 1000
	imageRunWindowMS  = 2 * 60 * 60 * 1000
	imageRunTimeBits  = 27
	imageRunTimeMask  = 1<<imageRunTimeBits - 1
)

type imagePackedRunBuilder struct {
	groups, records imageSection
}

func (b *imagePackedRunBuilder) size() uint64 {
	return uint64(b.groups.size) + uint64(b.records.size)
}

func (b *imagePackedRunBuilder) build(ctx context.Context, root *os.Root, runs []run, base int64) error {
	var group [imageRunGroupSize]byte
	var scratch [imageRestartRows * (7 + 8)]byte
	for block := range slices.Chunk(runs, imageRestartRows) {
		if err := ctx.Err(); err != nil {
			return err
		}
		boundsWidth := imageRunBoundsWidth(block, base)
		start := block[0].Offset
		offsetWidth := imagePackedWidth(block[len(block)-1].Offset - start)
		imageOrder.PutUint64(group[:8], start)
		imageOrder.PutUint32(group[8:12], b.records.size)
		group[12], group[13] = byte(boundsWidth), byte(offsetWidth)
		if err := b.groups.append(root, group[:]); err != nil {
			return err
		}
		record := scratch[:0]
		for _, r := range block {
			first, last := uint64(r.MinMS-base), uint64(r.MaxMS-base)
			record = appendImagePacked(record, packImageRunBounds(first, last, boundsWidth), boundsWidth)
			record = appendImagePacked(record, r.Offset-start, offsetWidth)
		}
		if err := b.records.append(root, record); err != nil {
			return err
		}
	}
	return nil
}

func imagePackedWidth(v uint64) int { return max(1, (bits.Len64(v)+7)/8) }

func appendImagePacked(dst []byte, v uint64, width int) []byte {
	var buf [8]byte
	imageOrder.PutUint64(buf[:], v)
	return append(dst, buf[:width]...)
}

func imagePackedUint(src []byte, width int) uint64 {
	if len(src) >= 8 {
		return imageOrder.Uint64(src) & (^uint64(0) >> (64 - 8*width))
	}
	var buf [8]byte
	copy(buf[:], src[:width])
	return imageOrder.Uint64(buf[:])
}

// A run in one two-hour window uses distances from the window's edges.
// Groups containing longer runs use two full day-relative times.
func imageRunBoundsWidth(block []run, base int64) int {
	var residual uint64
	for _, r := range block {
		first, last := uint64(r.MinMS-base), uint64(r.MaxMS-base)
		window := first / imageRunWindowMS
		if last/imageRunWindowMS != window {
			return 7
		}
		residual |= first % imageRunWindowMS
		residual |= (window+1)*imageRunWindowMS - 1 - last
	}
	return max(4, (4+2*bits.Len64(residual)+7)/8)
}

func packImageRunBounds(first, last uint64, width int) uint64 {
	if width == 7 {
		return first | last<<imageRunTimeBits
	}
	window := first / imageRunWindowMS
	n := (width*8 - 4) / 2
	return window | (first%imageRunWindowMS)<<4 | ((window+1)*imageRunWindowMS-1-last)<<(4+n)
}

func unpackImageRunBounds(bounds uint64, width int) (first, last uint64) {
	if width == 7 {
		return bounds & imageRunTimeMask, bounds >> imageRunTimeBits
	}
	window := bounds & 15
	n := (width*8 - 4) / 2
	start := bounds >> 4 & (1<<n - 1)
	end := bounds >> (4 + n)
	base := window * imageRunWindowMS
	return base + start, base + imageRunWindowMS - 1 - end
}

type imagePackedRuns struct {
	groups, records []byte
	count           int
	base            int64
	rawEnd          uint64
}

func (m *imagePackedRuns) valid(ctx context.Context, rawStart uint64) bool {
	var end uint64
	left := m.count
	for at := 0; at < len(m.groups); at += imageRunGroupSize {
		if at%(imageRunGroupSize*4096) == 0 && ctx.Err() != nil {
			return false
		}
		group := m.groups[at:]
		width, offsetWidth := group[12], group[13]
		base := imageOrder.Uint64(group)
		if width < 4 || width > 7 || offsetWidth < 1 || offsetWidth > 8 ||
			base < rawStart || base >= m.rawEnd || uint64(imageOrder.Uint32(group[8:])) != end {
			return false
		}
		n := min(left, imageRestartRows)
		end += uint64(n) * uint64(width+offsetWidth)
		left -= n
	}
	if left != 0 || end != uint64(len(m.records)) {
		return false
	}
	for i := 0; i < m.count; i += imageRestartRows {
		if i%(imageRestartRows*4096) == 0 && ctx.Err() != nil {
			return false
		}
		_, entry, boundsWidth, offsetWidth := m.entry(i)
		if imagePackedUint(entry[boundsWidth:], offsetWidth) != 0 {
			return false
		}
	}
	return true
}

func (m *imagePackedRuns) entry(i int) (group, entry []byte, boundsWidth, offsetWidth int) {
	group = m.groups[i/imageRestartRows*imageRunGroupSize:]
	boundsWidth, offsetWidth = int(group[12]), int(group[13])
	start := int(imageOrder.Uint32(group[8:])) + i%imageRestartRows*(boundsWidth+offsetWidth)
	return group, m.records[start:], boundsWidth, offsetWidth
}

func (m *imagePackedRuns) bounds(entry []byte, width int) (int64, int64) {
	if width == 7 {
		// At least one offset byte follows, even in the final row.
		const boundsMask = 1<<56 - 1
		bounds := imageOrder.Uint64(entry) & boundsMask
		return m.base + int64(bounds&imageRunTimeMask), m.base + int64(bounds>>imageRunTimeBits)
	}
	first, last := unpackImageRunBounds(imagePackedUint(entry, width), width)
	return m.base + int64(first), m.base + int64(last)
}

func (m *imagePackedRuns) rawRange(i int, group, entry []byte, boundsWidth, offsetWidth int) (offset, length uint64) {
	base := imageOrder.Uint64(group)
	offset = base + imagePackedUint(entry[boundsWidth:], offsetWidth)
	end := m.rawEnd
	switch {
	case i+1 == m.count:
	case i%imageRestartRows == imageRestartRows-1:
		end = imageOrder.Uint64(group[imageRunGroupSize:])
	default:
		end = base + imagePackedUint(entry[2*boundsWidth+offsetWidth:], offsetWidth)
	}
	return offset, end - offset
}

func (m *imagePackedRuns) recordStart(row int) int64 {
	if row == m.count {
		return int64(len(m.groups)) + int64(len(m.records))
	}
	group := m.groups[row/imageRestartRows*imageRunGroupSize:]
	return int64(len(m.groups)) + int64(imageOrder.Uint32(group[8:])) +
		int64(row%imageRestartRows)*int64(group[12]+group[13])
}
