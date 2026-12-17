package mimirblocks

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"strings"
	"sync/atomic"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/encoding"
	"github.com/prometheus/prometheus/tsdb/index"
)

type sparseIndex struct {
	object *remoteObject
	*mappedHeader
	sections      atomic.Pointer[indexSections]
	closeSections func() error
	sectionsDone  <-chan struct{}
}

func (s *sparseIndex) Close() error {
	var err error
	if s.closeSections != nil {
		err = s.closeSections()
	}
	return errors.Join(err, s.file.Close())
}

func (s *sparseIndex) walkPostings(ctx context.Context, name, value string, exact bool, visit func(string, int64) error) error {
	anchors := s.anchors(name)
	if anchors.count == 0 {
		return nil
	}
	start := 0
	if exact || value != "" {
		// Seek to the last anchor at or before the lower bound.
		lo, hi := 0, anchors.count
		for lo < hi {
			mid := lo + (hi-lo)/2
			a, err := anchors.at(mid)
			if err != nil {
				return err
			}
			if a.Value <= value {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo == 0 && exact {
			return nil
		}
		start = max(0, lo-1)
	}
	a, err := anchors.at(start)
	if err != nil {
		return err
	}
	if a.Table < s.PostingsEnd+8 || a.Table >= s.TableEnd {
		return errSparseHeader
	}
	c := indexCursor{ctx: ctx, object: s.object, pos: a.Table, end: s.TableEnd}
	if local := s.sections.Load(); local != nil {
		c.local = &local.postings
		c.base = s.PostingsEnd + 8
	}
	for c.pos < c.end {
		n, v, off, err := c.posting()
		if err != nil {
			return err
		}
		if string(n) != name || exact && string(v) > value ||
			!exact && value != "" && string(v) > value && !strings.HasPrefix(string(v), value) {
			break
		}
		if off < s.PostingsStart || off > s.PostingsEnd-8 {
			return errors.New("postings offset is out of bounds")
		}
		if exact && string(v) == value || !exact && strings.HasPrefix(string(v), value) {
			if err := visit(string(v), off); err != nil || exact {
				return err
			}
		}
	}
	return ctx.Err()
}

func (s *sparseIndex) Postings(ctx context.Context, name string, values ...string) (index.Postings, error) {
	var sets []index.Postings
	for _, value := range values {
		err := s.walkPostings(ctx, name, value, true, func(_ string, off int64) error {
			p, err := s.readPosting(ctx, off)
			if err == nil {
				sets = append(sets, p)
			}
			return err
		})
		if err != nil {
			return nil, err
		}
	}
	return index.Merge(ctx, sets...), nil
}

func (s *sparseIndex) PostingsForLabelMatching(ctx context.Context, name string, match func(string) bool) index.Postings {
	return s.postingsForLabelMatching(ctx, name, "", match)
}

func (s *sparseIndex) postingsForLabelMatching(ctx context.Context, name, prefix string, match func(string) bool) index.Postings {
	var sets []index.Postings
	err := s.walkPostings(ctx, name, prefix, false, func(value string, off int64) error {
		if !match(value) {
			return nil
		}
		p, err := s.readPosting(ctx, off)
		if err == nil {
			sets = append(sets, p)
		}
		return err
	})
	if err != nil {
		return index.ErrPostings(err)
	}
	return index.Merge(ctx, sets...)
}

func (s *sparseIndex) Labels(ctx context.Context, name string) ([]string, error) {
	var found []string
	if name == "" {
		for i := 0; i < len(s.directory)/labelRecord; i++ {
			if label := s.labelName(i); len(label) != 0 {
				found = append(found, string(label))
			}
		}
		return found, ctx.Err()
	}
	err := s.walkPostings(ctx, name, "", false, func(v string, _ int64) error {
		found = append(found, v)
		return nil
	})
	return found, err
}

func (s *sparseIndex) symbol(ctx context.Context, ref uint32) (string, error) {
	if ref >= s.SymbolCount {
		return "", fmt.Errorf("unknown TSDB symbol %d", ref)
	}
	if local := s.sections.Load(); local != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		return local.symbol(ref)
	}
	cache := s.object.pages.symbols
	if cache != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if value, ok := cache.get(s.object, ref); ok {
			return value, nil
		}
	}
	group := ref / symbolStride
	c := indexCursor{ctx: ctx, object: s.object, pos: s.symbolOffset(group), end: s.SymbolEnd}
	for i := group * symbolStride; i < ref; i++ {
		if _, err := c.str(); err != nil {
			return "", err
		}
	}
	v, err := c.str()
	if err != nil {
		return "", err
	}
	value := string(v)
	if cache != nil {
		cache.put(s.object, ref, value)
	}
	return value, nil
}

func (s *sparseIndex) seriesOffset(ref storage.SeriesRef) (int64, error) {
	if uint64(ref) > uint64((s.SeriesEnd-5)/16) {
		return 0, errors.New("TSDB series reference is out of bounds")
	}
	off := int64(ref) * 16
	if off < s.SeriesStart || off > s.SeriesEnd-5 {
		return 0, errors.New("TSDB series reference is out of bounds")
	}
	return off, nil
}

func (s *sparseIndex) Series(ctx context.Context, ref storage.SeriesRef, builder *labels.ScratchBuilder, metas *[]chunks.Meta) error {
	return s.series(ctx, ref, builder, metas, nil)
}

func (s *sparseIndex) series(ctx context.Context, ref storage.SeriesRef, builder *labels.ScratchBuilder, metas *[]chunks.Meta, batch *sparseSeriesBatch) error {
	off, err := s.seriesOffset(ref)
	if err != nil {
		return err
	}
	var data []byte
	if batch != nil {
		data, err = batch.record(off)
		if err != nil {
			return err
		}
	}
	prefixLen := min(binary.MaxVarintLen64, s.SeriesEnd-off)
	var prefix []byte
	if int64(len(data)) >= prefixLen {
		prefix = data[:prefixLen]
	} else {
		prefix, err = s.object.read(ctx, off, prefixLen)
		if err != nil {
			return err
		}
	}
	n, k := binary.Uvarint(prefix)
	left := s.SeriesEnd - off - int64(k) - crc32.Size
	if k <= 0 || left < 0 || n > uint64(left) || n > maxObjectRead-crc32.Size {
		return errors.New("invalid TSDB series length")
	}
	end := int64(k) + int64(n) + crc32.Size
	if end <= int64(len(data)) {
		data = data[int64(k):end]
	} else {
		// A record may extend beyond the estimated range.
		data, err = s.object.read(ctx, off+int64(k), int64(n)+crc32.Size)
		if err != nil {
			return err
		}
	}
	if crc32.Checksum(data[:n], crcTable) != binary.BigEndian.Uint32(data[n:]) {
		return errors.New("TSDB series checksum mismatch")
	}
	dec := index.Decoder{LookupSymbol: func(_ context.Context, id uint32) (string, error) {
		return s.symbol(ctx, id)
	}}
	return dec.Series(data[:n], builder, metas)
}

func (s *sparseIndex) postingLength(ctx context.Context, off int64) (int64, error) {
	prefix, err := s.object.read(ctx, off, 8)
	if err != nil {
		return 0, err
	}
	length, count := int64(binary.BigEndian.Uint32(prefix)), int64(binary.BigEndian.Uint32(prefix[4:]))
	if length != 4+4*count || length > s.PostingsEnd-off-8 {
		return 0, errors.New("invalid TSDB postings length")
	}
	return length, nil
}

func (s *sparseIndex) readPosting(ctx context.Context, off int64) (index.Postings, error) {
	length, err := s.postingLength(ctx, off)
	if err != nil {
		return nil, err
	}
	if length > scanBytes {
		return newRangedPostings(ctx, s.object, off+4, length)
	}
	data, err := s.object.read(ctx, off+4, length+crc32.Size)
	if err != nil {
		return nil, err
	}
	if crc32.Checksum(data[:length], crcTable) != binary.BigEndian.Uint32(data[length:]) {
		return nil, errors.New("TSDB postings checksum mismatch")
	}
	// The merge may retain many small lists, so avoid pinning cache pages.
	_, p, err := index.DecodePostingsRaw(encoding.Decbuf{B: bytes.Clone(data[:length])})
	return p, err
}

// Large lists (including all-postings) are verified in fixed windows and kept
// as seekable iterators. Once a range is verified, If-Match pins later reads.
type rangedPostings struct {
	ctx         context.Context
	object      *remoteObject
	start, end  int64
	next        int64
	windowStart int64
	data        []byte
	ref         storage.SeriesRef
	valid       bool
	err         error
}

func newRangedPostings(ctx context.Context, o *remoteObject, off, length int64) (*rangedPostings, error) {
	span := postingsSpan{pageKey{o, off}, length}
	if o.pages.disk == nil || !o.pages.hasVerified(span) {
		if err := verifyPostings(ctx, o, off, length); err != nil {
			return nil, err
		}
		if o.pages.disk != nil {
			o.pages.markVerified(span)
		}
	}
	start := off + 4
	return &rangedPostings{ctx: ctx, object: o, start: start, next: start, end: off + length}, nil
}

func verifyPostings(ctx context.Context, o *remoteObject, off, length int64) error {
	read := o.get
	if o.pages.disk != nil {
		read = o.read
	}
	var crc uint32
	for pos := off; pos < off+length; {
		data, err := read(ctx, pos, min(scanBytes, off+length-pos))
		if err != nil {
			return err
		}
		crc = crc32.Update(crc, crcTable, data)
		pos += int64(len(data))
	}
	stored, err := read(ctx, off+length, crc32.Size)
	if err != nil {
		return err
	}
	if binary.BigEndian.Uint32(stored) != crc {
		return errors.New("TSDB postings checksum mismatch")
	}
	return nil
}

func (p *rangedPostings) at(pos int64) storage.SeriesRef {
	if p.err != nil {
		return 0
	}
	if off := pos - p.windowStart; off >= 0 && off+4 <= int64(len(p.data)) {
		return storage.SeriesRef(binary.BigEndian.Uint32(p.data[off:]))
	}
	if p.object.pages.disk != nil {
		p.windowStart = pos / pageBytes * pageBytes
		p.data, p.err = p.object.page(p.ctx, p.windowStart)
		if p.err == nil && pos-p.windowStart+4 > int64(len(p.data)) {
			var word []byte
			word, p.err = p.object.read(p.ctx, pos, 4)
			if p.err == nil {
				return storage.SeriesRef(binary.BigEndian.Uint32(word))
			}
		}
	} else {
		p.windowStart = p.start + (pos-p.start)/scanBytes*scanBytes
		p.data, p.err = p.object.get(p.ctx, p.windowStart, min(scanBytes, p.end-p.windowStart))
	}
	if p.err != nil {
		return 0
	}
	if pos-p.windowStart+4 > int64(len(p.data)) {
		p.err = io.ErrUnexpectedEOF
		return 0
	}
	return storage.SeriesRef(binary.BigEndian.Uint32(p.data[pos-p.windowStart:]))
}

func (p *rangedPostings) Next() bool {
	if p.err != nil || p.next == p.end {
		p.valid = false
		p.data = nil
		return false
	}
	p.ref = p.at(p.next)
	p.next += 4
	p.valid = p.err == nil
	return p.valid
}

func (p *rangedPostings) Seek(ref storage.SeriesRef) bool {
	if p.valid && p.ref >= ref {
		return true
	}
	lo, hi := int64(0), (p.end-p.next)/4
	if p.object.pages.disk != nil && hi > 0 {
		// Intersections usually advance a little at a time. Find a nearby
		// upper bound before binary search so these seeks stay on nearby pages.
		if p.at(p.next) >= ref {
			return p.Next()
		}
		lo = 1
		for step := int64(1); step < hi && p.err == nil; step *= 2 {
			if p.at(p.next+step*4) >= ref {
				hi = step + 1
				break
			}
			lo = step + 1
		}
	}
	for lo < hi && p.err == nil {
		mid := lo + (hi-lo)/2
		if p.at(p.next+mid*4) < ref {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	p.next += lo * 4
	return p.Next()
}

func (p *rangedPostings) At() storage.SeriesRef { return p.ref }
func (p *rangedPostings) Err() error            { return p.err }
