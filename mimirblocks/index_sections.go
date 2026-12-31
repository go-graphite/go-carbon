package mimirblocks

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"iter"
	"os"
	"path/filepath"

	"github.com/prometheus/prometheus/tsdb/fileutil"
	"golang.org/x/sync/errgroup"
)

const (
	sectionsMagic   = "MBIDX002"
	sectionsFixed   = 40
	sectionsExt     = ".sections"
	sectionCRCChunk = 16 << 20
	sectionRunBytes = 128 << 20
)

// indexSections holds the original symbol records, their dense position table,
// and independently compressed pages of the postings-offset table. Series and
// postings lists still use the verified remote page reader.
type indexSections struct {
	file     *fileutil.MmapFile
	symbols  []byte
	postings postingsPages
	offsets  []byte
}

func (s *indexSections) symbol(ref uint32) (string, error) {
	off := binary.LittleEndian.Uint32(s.offsets[int(ref)*4:])
	if uint64(off) >= uint64(len(s.symbols)) {
		return "", errSparseHeader
	}
	b := s.symbols[off:]
	n, k := binary.Uvarint(b)
	if k <= 0 || n > uint64(len(b)-k) || n > maxIndexString {
		return "", errSparseHeader
	}
	return string(b[k : k+int(n)]), nil
}

func sectionSize(h *mappedHeader) (symbols, postings, size int64) {
	if h.SymbolCount != 0 {
		symbols = h.SymbolEnd - h.symbolOffset(0)
	}
	postings = h.TableEnd - (h.PostingsEnd + 8)
	size = sectionsCapacity(symbols, postings, h.SymbolCount)
	return
}

// Reserve the full build size, including the uncompressed input.
func sectionsCapacity(symbols, postings int64, count uint32) int64 {
	return sectionsFixed + symbols + int64(count)*4 + postingsDirectoryBytes(postings) + postings
}

// Disk admission stays conservative across restarts. A corrupt file is
// replaceable under the same reservation, including the temporary raw table.
func restoredSectionsCost(name string, size int64) int64 {
	f, err := os.Open(name)
	if err != nil {
		return 0
	}
	defer f.Close()
	var header [sectionsFixed]byte
	if _, err := io.ReadFull(f, header[:]); err != nil || string(header[:8]) != sectionsMagic {
		return 0
	}
	symbols := binary.LittleEndian.Uint64(header[8:])
	postings := binary.LittleEndian.Uint64(header[16:])
	count := binary.LittleEndian.Uint64(header[24:])
	if symbols > uint64(^uint32(0)) || postings > uint64(^uint32(0)) || count > uint64(^uint32(0)) {
		return 0
	}
	capacity := sectionsCapacity(int64(symbols), int64(postings), uint32(count))
	if size < capacity-int64(postings) || size > capacity {
		return 0
	}
	return diskPageCost(capacity)
}

func openIndexSections(ctx context.Context, name string, o *remoteObject, h *mappedHeader) (*indexSections, error) {
	info, err := os.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() < sectionsFixed ||
		info.Size() > int64(int(^uint(0)>>1)) {
		return nil, errSparseHeader
	}
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var header [sectionsFixed]byte
	if _, err := io.ReadFull(f, header[:]); err != nil {
		return nil, err
	}
	symBytes := int64(binary.LittleEndian.Uint64(header[8:]))
	postBytes := h.TableEnd - (h.PostingsEnd + 8)
	postStart := sectionsCapacity(symBytes, postBytes, h.SymbolCount) - postBytes
	if string(header[:8]) != sectionsMagic || symBytes < 0 ||
		(h.SymbolCount > 0 && symBytes != h.SymbolEnd-h.symbolOffset(0)) ||
		(h.SymbolCount == 0 && symBytes != 0) || postBytes < 0 ||
		binary.LittleEndian.Uint64(header[16:]) != uint64(postBytes) ||
		binary.LittleEndian.Uint64(header[24:]) != uint64(h.SymbolCount) ||
		postStart > info.Size() || info.Size()-postStart > postBytes {
		return nil, errSparseHeader
	}
	crc, err := sectionsCRC(ctx, f, info.Size(), header[:32], o)
	if err != nil {
		return nil, err
	}
	if crc != binary.LittleEndian.Uint32(header[32:]) {
		return nil, errSparseHeader
	}
	file, err := fileutil.OpenMmapFile(name)
	if err != nil {
		return nil, err
	}
	data := file.Bytes()
	if int64(len(data)) != info.Size() {
		return nil, errors.Join(errSparseHeader, file.Close())
	}
	offsets := sectionsFixed + symBytes
	directory := offsets + int64(h.SymbolCount)*4
	postings := postingsPages{postBytes, data[directory:postStart], data[postStart:]}
	if !postings.valid() {
		return nil, errors.Join(errSparseHeader, file.Close())
	}
	return &indexSections{file, data[sectionsFixed:offsets], postings, data[offsets:directory]}, nil
}

// Validate using capped streaming reads so startup does not fault the entire
// header into the process's mapped RSS.
func sectionsCRC(ctx context.Context, f *os.File, size int64, layout []byte, o *remoteObject) (uint32, error) {
	crc := crc32.New(crcTable)
	_, _ = crc.Write(o.id[:])
	_, _ = crc.Write(layout)
	buf := make([]byte, 128<<10)
	for pos := int64(sectionsFixed); pos < size; {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		part := buf[:min(int64(len(buf)), size-pos)]
		if _, err := f.ReadAt(part, pos); err != nil {
			return 0, err
		}
		_, _ = crc.Write(part)
		pos += int64(len(part))
	}
	return crc.Sum32(), nil
}

// buildIndexSections downloads the two TOC-bounded payloads, verifies their
// checksums and publishes the compact sidecar when it is complete.
func buildIndexSections(ctx context.Context, name string, o *remoteObject, h *mappedHeader, runBytes int64) error {
	toc, err := readIndexTOC(ctx, o)
	if err != nil {
		return err
	}
	if toc.Series != uint64(h.SeriesStart) || toc.LabelIndices != uint64(h.SeriesEnd) ||
		toc.Postings != uint64(h.PostingsStart) || toc.PostingsTable != uint64(h.PostingsEnd) {
		return errSparseHeader
	}
	symbols, count, err := indexSection(ctx, o, int64(toc.Symbols), int64(toc.Series))
	if err != nil {
		return err
	}
	postings, postCount, err := indexSection(ctx, o, int64(toc.PostingsTable), o.size-indexTOCSize)
	if err != nil {
		return err
	}
	symBytes, postBytes, size := sectionSize(h)
	if count != h.SymbolCount || symbols.pos != symbols.end-symBytes || symbols.end != h.SymbolEnd ||
		postings.pos != postings.end-postBytes || postings.end != h.TableEnd {
		return errSparseHeader
	}
	f, err := os.CreateTemp(filepath.Dir(name), ".sections-tmp-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err := f.Truncate(size); err != nil {
		return err
	}
	postStart := size - postBytes
	g, download := errgroup.WithContext(ctx)
	// Two builds share the tenant's GET semaphore, leaving room for queries.
	g.SetLimit(3)
	for _, section := range []struct {
		start, end, dst int64
	}{
		{symbols.pos, symbols.end, sectionsFixed},
		{postings.pos, postings.end, postStart},
	} {
		for start, length := range sectionRuns(section.start, section.end, runBytes) {
			if download.Err() != nil {
				break
			}
			off := section.dst + start - section.start
			g.Go(func() error {
				return o.writeSectionRange(download, f, off, start, length)
			})
		}
	}
	if err := g.Wait(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	size, err = finishIndexSections(ctx, f, o, h, symbols, postings, postCount)
	if err != nil {
		return err
	}
	if err := f.Truncate(size); err != nil {
		return err
	}
	var header [sectionsFixed]byte
	copy(header[:], sectionsMagic)
	binary.LittleEndian.PutUint64(header[8:], uint64(symBytes))
	binary.LittleEndian.PutUint64(header[16:], uint64(postBytes))
	binary.LittleEndian.PutUint64(header[24:], uint64(count))
	crc, err := sectionsCRC(ctx, f, size, header[:32], o)
	if err != nil {
		return err
	}
	binary.LittleEndian.PutUint32(header[32:], crc)
	if _, err := f.WriteAt(header[:], 0); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), name)
}

func sectionRuns(start, end, limit int64) iter.Seq2[int64, int64] {
	return func(yield func(int64, int64) bool) {
		for offset := start; offset < end; {
			length := min(limit, end-offset)
			if !yield(offset, length) {
				return
			}
			offset += length
		}
	}
}

func finishIndexSections(ctx context.Context, f *os.File, o *remoteObject, h *mappedHeader, symbols, postings *indexCursor, postCount uint32) (int64, error) {
	file, err := fileutil.OpenMmapFile(f.Name())
	if err != nil {
		return 0, err
	}
	defer file.Close()
	symBytes, postBytes, size := sectionSize(h)
	offsetStart := sectionsFixed + symBytes
	postStart := size - postBytes
	data := file.Bytes()
	symbolData, postingData := data[sectionsFixed:offsetStart], data[postStart:]
	if err := verifySectionBytes(ctx, o, symbols.end, h.SymbolCount, symbolData); err != nil {
		return 0, err
	}
	if err := verifySectionBytes(ctx, o, postings.end, postCount, postingData); err != nil {
		return 0, err
	}
	c := indexCursor{ctx: ctx, object: o, pos: symbols.pos, end: symbols.end, buf: symbolData}
	offsets := bufio.NewWriterSize(io.NewOffsetWriter(f, offsetStart), 128<<10)
	var word [4]byte
	for ref := uint32(0); ref < h.SymbolCount; ref++ {
		if ref%symbolStride == 0 && c.pos != h.symbolOffset(ref/symbolStride) {
			return 0, errSparseHeader
		}
		if ref%4096 == 0 && ctx.Err() != nil {
			return 0, ctx.Err()
		}
		binary.LittleEndian.PutUint32(word[:], uint32(c.pos-symbols.pos))
		if _, err := offsets.Write(word[:]); err != nil {
			return 0, err
		}
		if _, err := c.str(); err != nil {
			return 0, err
		}
	}
	if c.pos != c.end {
		return 0, errSparseHeader
	}
	if err := offsets.Flush(); err != nil {
		return 0, err
	}
	return packPostings(ctx, f, offsetStart+int64(h.SymbolCount)*4, postStart, postingData)
}

func verifySectionBytes(ctx context.Context, o *remoteObject, end int64, count uint32, data []byte) error {
	want, err := o.get(ctx, end, 4)
	if err != nil {
		return err
	}
	var word [4]byte
	binary.BigEndian.PutUint32(word[:], count)
	crc := crc32.Checksum(word[:], crcTable)
	for len(data) != 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := min(len(data), sectionCRCChunk)
		crc = crc32.Update(crc, crcTable, data[:n])
		data = data[n:]
	}
	if binary.BigEndian.Uint32(want) != crc {
		return errors.New("index section checksum mismatch")
	}
	return nil
}
