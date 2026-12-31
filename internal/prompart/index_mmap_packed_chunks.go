package prompart

import (
	"context"
	"encoding/binary"
	"math/bits"
	"os"
	"sort"

	"github.com/prometheus/prometheus/tsdb/tombstones"
)

const (
	imageChunkGroupSize   = 20 // Literal/ref bases, literal/ref bitmaps, and the run-bounds bitmap.
	imageChunkWindow      = 4096
	imageChunkWindowBytes = 256 << 10
	imageChunkVarintLimit = 32
	imageDenseChunkSize   = 8
	imageChunkDenseRecord = uint32(1 << 31)
)

type imagePackedChunkBuilder struct {
	groups, ends, refs, bounds  imageSection
	literal, duplicate, usesRun uint32
	recent                      map[string]uint32
	recentBytes, seen           int
	record                      []byte
	denseBytes                  uint64
}

func (b *imagePackedChunkBuilder) size() uint64 {
	return b.directorySize() + uint64(b.bounds.size)
}

func (b *imagePackedChunkBuilder) directorySize() uint64 {
	return uint64(b.groups.size) + uint64(b.ends.size) + uint64(b.refs.size)
}

func (b *imagePackedChunkBuilder) build(ctx context.Context, root *os.Root, p *sealedPart) error {
	base := p.desc.SourceBounds.MinTime
	return visitImageSourceRuns(ctx, p, func(i int, sealed *sourceRun) error {
		bit := uint32(1) << (i % imageRestartRows)
		if len(sealed.chunks) == 1 && len(sealed.deleted) == 0 {
			b.usesRun |= bit
		} else if err := b.add(root, sealed, base, bit); err != nil {
			return err
		}
		if i%imageRestartRows != imageRestartRows-1 && i+1 != len(p.runs) {
			return nil
		}
		var group [imageChunkGroupSize]byte
		imageOrder.PutUint32(group[:4], b.ends.size/4-uint32(bits.OnesCount32(b.literal)))
		imageOrder.PutUint32(group[4:8], b.refs.size/4-uint32(bits.OnesCount32(b.duplicate)))
		imageOrder.PutUint32(group[8:12], b.literal)
		imageOrder.PutUint32(group[12:16], b.duplicate)
		imageOrder.PutUint32(group[16:], b.usesRun)
		b.literal, b.duplicate, b.usesRun = 0, 0, 0
		return b.groups.append(root, group[:])
	})
}

func (b *imagePackedChunkBuilder) add(root *os.Root, sealed *sourceRun, base int64, bit uint32) error {
	dense := len(sealed.chunks) > imageChunkVarintLimit
	b.record = b.record[:0]
	for _, chunk := range sealed.chunks {
		if (tombstones.Interval{Mint: chunk.MinTime, Maxt: chunk.MaxTime}).IsSubrange(sealed.deleted) {
			continue
		}
		b.denseBytes += imageChunkSize
		first, last := uint64(chunk.MinTime-base), uint64(chunk.MaxTime-base)
		if dense {
			b.record = imageOrder.AppendUint32(b.record, uint32(first))
			b.record = imageOrder.AppendUint32(b.record, uint32(last))
		} else {
			// Public imports retain whole source chunks. Their continuation
			// bit is zero, unlike rows from a day-split source block.
			b.record = binary.AppendUvarint(b.record, first<<1)
			b.record = binary.AppendUvarint(b.record, last-first)
		}
	}
	if len(b.record) == 0 {
		return nil
	}
	if b.seen == imageChunkWindow {
		clear(b.recent)
		b.recentBytes, b.seen = 0, 0
	}
	b.seen++
	var entry [4]byte
	if !dense {
		if ref, ok := b.recent[string(b.record)]; ok {
			b.duplicate |= bit
			imageOrder.PutUint32(entry[:], ref)
			return b.refs.append(root, entry[:])
		}
		if len(b.record) <= imageChunkWindowBytes-b.recentBytes {
			if b.recent == nil {
				b.recent = make(map[string]uint32)
			}
			b.recent[string(b.record)] = b.ends.size / 4
			b.recentBytes += len(b.record)
		}
	}
	if err := b.bounds.append(root, b.record); err != nil {
		return err
	}
	end := b.bounds.size
	if dense {
		end |= imageChunkDenseRecord
	}
	imageOrder.PutUint32(entry[:], end)
	b.literal |= bit
	return b.ends.append(root, entry[:])
}

type imagePackedChunks struct {
	groups, ends, refs, bounds []byte
}

func splitImagePackedChunks(directory, bounds []byte, groups int) (imagePackedChunks, bool) {
	m := imagePackedChunks{bounds: bounds}
	if groups == 0 || groups > len(directory)/imageChunkGroupSize {
		return m, false
	}
	size := groups * imageChunkGroupSize
	m.groups = directory[:size]
	last := m.groups[size-imageChunkGroupSize:]
	ends := 4 * (uint64(imageOrder.Uint32(last)) + uint64(bits.OnesCount32(imageOrder.Uint32(last[8:]))))
	refs := 4 * (uint64(imageOrder.Uint32(last[4:])) + uint64(bits.OnesCount32(imageOrder.Uint32(last[12:]))))
	if ends+refs != uint64(len(directory)-size) {
		return m, false
	}
	m.ends, m.refs = directory[size:size+int(ends)], directory[size+int(ends):]
	return m, true
}

func (m *imagePackedChunks) valid(ctx context.Context, rows int) bool {
	var ends, refs uint32
	for at := 0; at < len(m.groups); at += imageChunkGroupSize {
		if at%(imageChunkGroupSize*4096) == 0 && ctx.Err() != nil {
			return false
		}
		group := m.groups[at:]
		literal, duplicate, usesRun := imageOrder.Uint32(group[8:]), imageOrder.Uint32(group[12:]), imageOrder.Uint32(group[16:])
		if imageOrder.Uint32(group) != ends || imageOrder.Uint32(group[4:]) != refs ||
			literal&duplicate != 0 || (literal|duplicate)&usesRun != 0 ||
			(literal|duplicate|usesRun)>>min(rows, imageRestartRows) != 0 {
			return false
		}
		ends += uint32(bits.OnesCount32(literal))
		refs += uint32(bits.OnesCount32(duplicate))
		rows -= min(rows, imageRestartRows)
	}
	for i := uint32(0); i < refs; i++ {
		if i%4096 == 0 && ctx.Err() != nil {
			return false
		}
		if imageOrder.Uint32(m.refs[i*4:]) >= ends {
			return false
		}
	}
	var previous uint32
	for i := uint32(0); i < ends; i++ {
		if i%4096 == 0 && ctx.Err() != nil {
			return false
		}
		entry := imageOrder.Uint32(m.ends[i*4:])
		end := entry & imageChunkEndMask
		if end <= previous || uint64(end) > uint64(len(m.bounds)) ||
			entry&imageChunkDenseRecord != 0 && (end-previous)%imageDenseChunkSize != 0 {
			return false
		}
		previous = end
	}
	return uint64(previous) == uint64(len(m.bounds))
}

// At most one restart, one reference (for shared records) and two adjacent
// literal ends are read. Empty and single-chunk rows stop at the restart.
func (m *imagePackedChunks) record(i int) (record []byte, usesRun, dense bool) {
	group := m.groups[i/imageRestartRows*imageChunkGroupSize:]
	bit := uint32(1) << (i % imageRestartRows)
	if imageOrder.Uint32(group[16:])&bit != 0 {
		return nil, true, false
	}
	literal := imageOrder.Uint32(group[8:])
	var ordinal uint32
	if literal&bit != 0 {
		ordinal = imageOrder.Uint32(group) + uint32(bits.OnesCount32(literal&(bit-1)))
	} else {
		duplicate := imageOrder.Uint32(group[12:])
		if duplicate&bit == 0 {
			return nil, false, false
		}
		ref := imageOrder.Uint32(group[4:]) + uint32(bits.OnesCount32(duplicate&(bit-1)))
		ordinal = imageOrder.Uint32(m.refs[ref*4:])
	}
	var start uint32
	if ordinal != 0 {
		start = imageOrder.Uint32(m.ends[(ordinal-1)*4:]) & imageChunkEndMask
	}
	end := imageOrder.Uint32(m.ends[ordinal*4:])
	return m.bounds[start : end&imageChunkEndMask], false, end&imageChunkDenseRecord != 0
}

type imageChunkCursor struct {
	b     []byte
	dense bool
}

func (c *imageChunkCursor) next() (first, last uint64, ok bool) {
	if c.dense {
		first, last = uint64(imageOrder.Uint32(c.b)), uint64(imageOrder.Uint32(c.b[4:]))
		c.b = c.b[imageDenseChunkSize:]
	} else {
		marker, n := binary.Uvarint(c.b)
		if n <= 0 {
			return 0, 0, false
		}
		length, width := binary.Uvarint(c.b[n:])
		if width <= 0 || length >= imageDayMS {
			return 0, 0, false
		}
		first = marker >> 1
		last = first + length
		c.b = c.b[n+width:]
	}
	return first, last, first <= last && last < imageDayMS
}

func (m *mappedIndex) packedChunkOverlaps(i int, window sourceWindow) bool {
	record, usesRun, dense := m.packedChunks.record(i)
	if usesRun {
		return true // The row already passed the run bounds check.
	}
	base := m.packedRuns.base
	if dense {
		n := len(record) / imageDenseChunkSize
		at := sort.Search(n, func(j int) bool {
			return base+int64(imageOrder.Uint32(record[j*imageDenseChunkSize+4:])) >= window.start
		})
		return at < n && base+int64(imageOrder.Uint32(record[at*imageDenseChunkSize:])) <= window.end
	}
	for c := (imageChunkCursor{b: record}); len(c.b) != 0; {
		first, last, _ := c.next() // Verified when the sidecar was opened.
		if base+int64(first) > window.end {
			return false
		}
		if base+int64(last) >= window.start {
			return true
		}
	}
	return false
}

func (m *mappedIndex) validatePackedChunks(i int, r run) bool {
	record, _, dense := m.packedChunks.record(i)
	base := m.packedRuns.base
	var previous int64
	for c, n := (imageChunkCursor{record, dense}), 0; len(c.b) != 0; n++ {
		first, last, ok := c.next()
		if !ok || !dense && n >= imageChunkVarintLimit {
			return false
		}
		from, until := base+int64(first), base+int64(last)
		if from < r.MinMS || until > r.MaxMS || n > 0 && from <= previous {
			return false
		}
		previous = until
	}
	return true
}
