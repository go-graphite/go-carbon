package mimirblocks

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"slices"
	"sort"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

const (
	headerMagic  = "MBHDR001"
	headerFixed  = 80
	labelRecord  = 32
	anchorRecord = 24
)

var errSparseHeader = errors.New("invalid cached sparse index header")

// The fixed-width directory lets queries seek directly to label and symbol
// restarts without decoding a header into heap allocations on restart.
type mappedHeader struct {
	file *fileutil.MmapFile
	sparseHeader
	layout    []byte
	symbols   []byte
	directory []byte
}

type mappedAnchors struct {
	data  []byte
	count int
}

func (a mappedAnchors) at(i int) (postingAnchor, error) {
	r := a.data[i*anchorRecord:]
	off, n, table := binary.LittleEndian.Uint64(r), binary.LittleEndian.Uint64(r[8:]), binary.LittleEndian.Uint64(r[16:])
	if off < uint64(a.count)*anchorRecord || off > uint64(len(a.data)) || n > uint64(len(a.data))-off {
		return postingAnchor{}, errSparseHeader
	}
	return postingAnchor{string(a.data[off : off+n]), int64(table)}, nil
}

func (h *mappedHeader) labelName(i int) []byte {
	r := h.directory[i*labelRecord:]
	off, n := binary.LittleEndian.Uint64(r), binary.LittleEndian.Uint32(r[8:])
	return h.layout[off : off+uint64(n)]
}

func (h *mappedHeader) anchors(name string) mappedAnchors {
	n := len(h.directory) / labelRecord
	i := sort.Search(n, func(i int) bool { return string(h.labelName(i)) >= name })
	if i == n || string(h.labelName(i)) != name {
		return mappedAnchors{}
	}
	r := h.directory[i*labelRecord:]
	off, nbytes := binary.LittleEndian.Uint64(r[16:]), binary.LittleEndian.Uint64(r[24:])
	return mappedAnchors{h.layout[off : off+nbytes], int(binary.LittleEndian.Uint32(r[12:]))}
}

func (h *mappedHeader) symbolOffset(i uint32) int64 {
	return int64(binary.LittleEndian.Uint64(h.symbols[int(i)*8:]))
}

func (h *sparseHeader) encode() []byte {
	names := make([]string, 0, len(h.Postings))
	for name := range h.Postings {
		names = append(names, name)
	}
	slices.Sort(names)
	dir := headerFixed + len(h.SymbolOffsets)*8
	b := make([]byte, dir+len(names)*labelRecord)
	copy(b, headerMagic)
	for i, v := range []int64{
		int64(h.SymbolCount), h.SymbolEnd, h.TableEnd, h.PostingsStart,
		h.PostingsEnd, h.SeriesStart, h.SeriesEnd, int64(len(h.SymbolOffsets)), int64(len(names)),
	} {
		binary.LittleEndian.PutUint64(b[8+i*8:], uint64(v))
	}
	for i, off := range h.SymbolOffsets {
		binary.LittleEndian.PutUint64(b[headerFixed+i*8:], uint64(off))
	}
	for i, name := range names {
		anchors := h.Postings[name]
		nameAt := len(b)
		b = append(b, name...)
		base := len(b)
		b = append(b, make([]byte, len(anchors)*anchorRecord)...)
		for j, a := range anchors {
			r := b[base+j*anchorRecord:]
			binary.LittleEndian.PutUint64(r, uint64(len(b)-base))
			binary.LittleEndian.PutUint64(r[8:], uint64(len(a.Value)))
			binary.LittleEndian.PutUint64(r[16:], uint64(a.Table))
			b = append(b, a.Value...)
		}
		r := b[dir+i*labelRecord:]
		binary.LittleEndian.PutUint64(r, uint64(nameAt))
		binary.LittleEndian.PutUint32(r[8:], uint32(len(name)))
		binary.LittleEndian.PutUint32(r[12:], uint32(len(anchors)))
		binary.LittleEndian.PutUint64(r[16:], uint64(base))
		binary.LittleEndian.PutUint64(r[24:], uint64(len(b)-base))
	}
	return b
}

func decodeMappedHeader(b []byte, size int64) (*mappedHeader, error) {
	if len(b) < headerFixed || string(b[:8]) != headerMagic {
		return nil, errSparseHeader
	}
	word := func(i int) uint64 { return binary.LittleEndian.Uint64(b[i*8:]) }
	count, restarts := word(1), word(8)
	if count > uint64(^uint32(0)) || restarts != (count+symbolStride-1)/symbolStride ||
		restarts > uint64(len(b)-headerFixed)/8 {
		return nil, errSparseHeader
	}
	dir := headerFixed + int(restarts)*8
	n := word(9)
	if n > uint64(len(b)-dir)/labelRecord {
		return nil, errSparseHeader
	}
	end := dir + int(n)*labelRecord
	h := &mappedHeader{
		layout: b, symbols: b[headerFixed:dir], directory: b[dir:end],
		sparseHeader: sparseHeader{
			SymbolCount: uint32(count), SymbolEnd: int64(word(2)), TableEnd: int64(word(3)),
			PostingsStart: int64(word(4)), PostingsEnd: int64(word(5)),
			SeriesStart: int64(word(6)), SeriesEnd: int64(word(7)),
		},
	}
	if h.SymbolEnd <= 5 || h.SymbolEnd > h.SeriesStart || h.SeriesStart > h.SeriesEnd ||
		h.SeriesEnd > h.PostingsStart || h.PostingsStart > h.PostingsEnd ||
		h.PostingsEnd > h.TableEnd || h.TableEnd > size-52 {
		return nil, errSparseHeader
	}
	for i := uint32(0); uint64(i) < restarts; i++ {
		off := h.symbolOffset(i)
		if off < 5 || off >= h.SymbolEnd || i > 0 && off <= h.symbolOffset(i-1) {
			return nil, errSparseHeader
		}
	}
	var previous []byte
	for i := 0; i < int(n); i++ {
		r := h.directory[i*labelRecord:]
		off := binary.LittleEndian.Uint64(r)
		length := uint64(binary.LittleEndian.Uint32(r[8:]))
		count := uint64(binary.LittleEndian.Uint32(r[12:]))
		base, sz := binary.LittleEndian.Uint64(r[16:]), binary.LittleEndian.Uint64(r[24:])
		if off != uint64(end) || length > uint64(len(b))-off || base != off+length ||
			sz > uint64(len(b))-base || count == 0 || count > sz/anchorRecord {
			return nil, errSparseHeader
		}
		name := h.labelName(i)
		if i > 0 && bytes.Compare(previous, name) >= 0 {
			return nil, errSparseHeader
		}
		previous, end = name, int(base+sz)
	}
	if end != len(b) {
		return nil, errSparseHeader
	}
	return h, nil
}

func headerDigest(id [sha256.Size]byte, body []byte) []byte {
	hash := sha256.New()
	_, _ = hash.Write(id[:])
	_, _ = hash.Write(body)
	return hash.Sum(nil)
}
