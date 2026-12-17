package mimirblocks

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"

	"github.com/prometheus/prometheus/tsdb/index"
)

const (
	postingStride  = 256
	symbolStride   = 32
	maxIndexString = 1 << 20
)

// A sparse header keeps restart points for the sorted offset table and symbol
// section. Queries fetch the actual index records through the page cache.
type sparseHeader struct {
	SymbolOffsets []int64
	Postings      map[string][]postingAnchor
	SymbolCount   uint32
	SymbolEnd     int64
	TableEnd      int64
	SeriesStart   int64
	SeriesEnd     int64
	PostingsStart int64
	PostingsEnd   int64
}

type postingAnchor struct {
	Value string
	Table int64
}

type indexCursor struct {
	ctx      context.Context
	object   *remoteObject
	pos, end int64
	buf      []byte
	checksum hash.Hash32
	hashed   []byte
	persist  func([]byte)
}

func (c *indexCursor) take(n int) ([]byte, error) {
	if n < 0 || int64(n) > c.end-c.pos {
		return nil, io.ErrUnexpectedEOF
	}
	if len(c.buf) < n {
		var b []byte
		var err error
		if c.checksum != nil {
			c.hashConsumed()
			b, err = c.object.get(c.ctx, c.pos, min(c.end-c.pos, scanBytes))
		} else {
			b, err = c.object.page(c.ctx, c.pos)
			if err == nil && len(b) < n {
				b, err = c.object.read(c.ctx, c.pos, int64(n))
			}
		}
		if err != nil {
			return nil, err
		}
		c.buf = b[:min(int64(len(b)), c.end-c.pos)]
		if c.checksum != nil {
			c.hashed = c.buf
		}
	}
	b := c.buf[:n]
	c.buf = c.buf[n:]
	c.pos += int64(n)
	return b, nil
}

func (c *indexCursor) hashConsumed() {
	consumed := c.hashed[:len(c.hashed)-len(c.buf)]
	_, _ = c.checksum.Write(consumed)
	if c.persist != nil {
		c.persist(consumed)
	}
}

func (c *indexCursor) uvarint() (uint64, error) {
	if n, k := binary.Uvarint(c.buf); k > 0 {
		_, err := c.take(k)
		return n, err
	}
	var b [binary.MaxVarintLen64]byte
	for i := range b {
		v, err := c.take(1)
		if err != nil {
			return 0, err
		}
		b[i] = v[0]
		if b[i] < 128 {
			if n, k := binary.Uvarint(b[:i+1]); k > 0 {
				return n, nil
			}
			break
		}
	}
	return 0, errors.New("invalid index varint")
}

func (c *indexCursor) str() ([]byte, error) {
	n, err := c.uvarint()
	if err != nil {
		return nil, err
	}
	if n > maxIndexString {
		return nil, errors.New("index string exceeds read budget")
	}
	return c.take(int(n))
}

func (c *indexCursor) posting() ([]byte, []byte, int64, error) {
	if n, err := c.uvarint(); err != nil || n != 2 {
		return nil, nil, 0, errors.New("invalid postings key count")
	}
	name, err := c.str()
	if err != nil {
		return nil, nil, 0, err
	}
	value, err := c.str()
	if err != nil {
		return nil, nil, 0, err
	}
	offset, err := c.uvarint()
	if err != nil || offset >= uint64(c.object.size) {
		return nil, nil, 0, errors.New("invalid postings offset")
	}
	return name, value, int64(offset), nil
}

func indexSection(ctx context.Context, o *remoteObject, start, end int64) (*indexCursor, uint32, error) {
	if end-start < 12 {
		return nil, 0, errors.New("short index section")
	}
	b, err := o.get(ctx, start, 8)
	if err != nil {
		return nil, 0, err
	}
	n := int64(binary.BigEndian.Uint32(b))
	count := binary.BigEndian.Uint32(b[4:])
	if n < 4 || n > end-start-8 || int64(count) > n-4 {
		return nil, 0, errors.New("invalid index section length or count")
	}
	c := &indexCursor{ctx: ctx, object: o, pos: start + 8, end: start + 4 + n, checksum: crc32.New(crcTable)}
	_, _ = c.checksum.Write(b[4:])
	return c, count, nil
}

func (c *indexCursor) verify() error {
	if c.pos != c.end {
		return errors.New("invalid index section count")
	}
	b, err := c.object.get(c.ctx, c.end, 4)
	if err != nil {
		return err
	}
	c.hashConsumed()
	if binary.BigEndian.Uint32(b) != c.checksum.Sum32() {
		return errors.New("index section checksum mismatch")
	}
	return nil
}

const indexMagicSize, indexTOCSize = 5, 52

func readIndexTOC(ctx context.Context, o *remoteObject) (*index.TOC, error) {
	if o.size < indexMagicSize+indexTOCSize {
		return nil, errors.New("short TSDB index")
	}
	magic, err := o.get(ctx, 0, indexMagicSize)
	if err != nil {
		return nil, err
	}
	if binary.BigEndian.Uint32(magic) != index.MagicIndex || magic[4] != index.FormatV2 {
		return nil, fmt.Errorf("unsupported TSDB index header %x", magic)
	}
	tail, err := o.get(ctx, o.size-indexTOCSize, indexTOCSize)
	if err != nil {
		return nil, err
	}
	toc, err := index.NewTOCFromByteSlice(mappedBytes(tail))
	if err != nil {
		return nil, err
	}
	if toc.Symbols < indexMagicSize || toc.Series <= toc.Symbols || toc.LabelIndices < toc.Series ||
		toc.Postings < toc.LabelIndices || toc.PostingsTable < toc.Postings ||
		toc.PostingsTable > uint64(o.size-indexTOCSize) {
		return nil, errors.New("invalid TSDB index TOC")
	}
	return toc, nil
}

func newSparseHeader(toc *index.TOC, c *indexCursor, count uint32) *sparseHeader {
	return &sparseHeader{
		SymbolCount: count, SymbolEnd: c.end, Postings: make(map[string][]postingAnchor),
		SeriesStart: int64(toc.Series), SeriesEnd: int64(toc.LabelIndices),
		PostingsStart: int64(toc.Postings), PostingsEnd: int64(toc.PostingsTable),
	}
}

func buildSparseHeader(ctx context.Context, o *remoteObject, budget int64, sections *sectionsCache) (*sparseHeader, error) {
	toc, err := readIndexTOC(ctx, o)
	if err != nil {
		return nil, err
	}
	c, count, err := indexSection(ctx, o, int64(toc.Symbols), int64(toc.Series))
	if err != nil {
		return nil, err
	}
	h := newSparseHeader(toc, c, count)
	restarts := (int64(count) + symbolStride - 1) / symbolStride
	used := 256 + restarts*8
	if used > budget {
		return nil, errors.New("sparse header memory budget exceeded")
	}
	h.SymbolOffsets = make([]int64, 0, int(restarts))
	var table *indexCursor
	var tableCount uint32
	var sidecar *sectionWriter
	if sections != nil {
		table, tableCount, err = indexSection(ctx, o, int64(toc.PostingsTable), o.size-indexTOCSize)
		if err != nil {
			return nil, err
		}
		sidecar = sections.writer(c, table, count)
		if sidecar != nil {
			defer sidecar.discard()
		}
	}
	for i := uint32(0); i < count; i++ {
		if sidecar != nil {
			sidecar.symbol(c.pos)
		}
		if i%symbolStride == 0 {
			h.SymbolOffsets = append(h.SymbolOffsets, c.pos)
		}
		if _, err := c.str(); err != nil {
			return nil, err
		}
	}
	if err := c.verify(); err != nil {
		return nil, err
	}

	if table == nil {
		table, tableCount, err = indexSection(ctx, o, int64(toc.PostingsTable), o.size-indexTOCSize)
		if err != nil {
			return nil, err
		}
	}
	c, count = table, tableCount
	h.TableEnd = c.end
	var label string
	var prior []byte
	var inLabel int
	for i := uint32(0); i < count; i++ {
		pos := c.pos
		name, value, off, err := c.posting()
		if err != nil {
			return nil, err
		}
		if off < h.PostingsStart || off > h.PostingsEnd-8 {
			return nil, errors.New("index postings offset out of bounds")
		}
		if i == 0 || string(name) != label {
			if i != 0 && string(name) <= label {
				return nil, errors.New("unsorted postings labels")
			}
			label, inLabel = string(name), 0
			used += 128 + int64(len(label))
		} else if bytes.Compare(prior, value) >= 0 {
			return nil, errors.New("unsorted postings values")
		}
		prior = append(prior[:0], value...)
		if inLabel%postingStride == 0 {
			anchors := h.Postings[label]
			oldCap := cap(anchors)
			anchors = append(anchors, postingAnchor{string(value), pos})
			used += int64(cap(anchors)-oldCap)*32 + int64(len(value))
			if used > budget {
				return nil, errors.New("sparse header memory budget exceeded")
			}
			h.Postings[label] = anchors
		}
		inLabel++
	}
	if err := c.verify(); err != nil {
		return nil, err
	}
	if sidecar != nil {
		sidecar.publish(ctx, o)
	}
	return h, nil
}
