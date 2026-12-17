package mimirblocks

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"github.com/prometheus/prometheus/tsdb/fileutil"
	"golang.org/x/sync/errgroup"
)

const (
	sectionsMagic = "MBIDX001"
	sectionsFixed = 40
	sectionsExt   = ".sections"
)

// indexSections holds the original TSDB symbol and posting-offset records,
// followed by a uint32 position per symbol. Series and postings lists still
// use the verified page reader. Strings returned to callers own their bytes.
type indexSections struct {
	file     *fileutil.MmapFile
	symbols  []byte
	postings []byte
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
	size = sectionsFixed + symbols + postings + int64(h.SymbolCount)*4
	return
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
	if string(header[:8]) != sectionsMagic || symBytes < 0 ||
		(h.SymbolCount > 0 && symBytes != h.SymbolEnd-h.symbolOffset(0)) ||
		(h.SymbolCount == 0 && symBytes != 0) || postBytes < 0 ||
		binary.LittleEndian.Uint64(header[16:]) != uint64(postBytes) ||
		binary.LittleEndian.Uint64(header[24:]) != uint64(h.SymbolCount) ||
		symBytes > info.Size()-sectionsFixed || postBytes > info.Size()-sectionsFixed-symBytes ||
		info.Size()-sectionsFixed-symBytes-postBytes != int64(h.SymbolCount)*4 {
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
	post := sectionsFixed + symBytes
	offsets := post + postBytes
	return &indexSections{file, data[sectionsFixed:post], data[post:offsets], data[offsets:]}, nil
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

// buildIndexSections copies the two TOC-bounded payloads. Complete files use
// the same ETag-bound layout as the original index-sections cache.
func buildIndexSections(ctx context.Context, name string, o *remoteObject, h *mappedHeader) error {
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
	postStart := int64(sectionsFixed) + symBytes
	g, download := errgroup.WithContext(ctx)
	// Two builds share the tenant's GET semaphore, leaving room for queries.
	g.SetLimit(3)
	for _, section := range []struct {
		start, end, dst int64
	}{
		{symbols.pos, symbols.end, sectionsFixed},
		{postings.pos, postings.end, postStart},
	} {
		for start := section.start; start < section.end && download.Err() == nil; start += sectionReadBytes {
			length := min(sectionReadBytes, section.end-start)
			off := section.dst + start - section.start
			g.Go(func() error {
				data, err := o.getRange(download, start, length, sectionReadBytes)
				if err != nil {
					return err
				}
				_, err = f.WriteAt(data, off)
				return err
			})
		}
	}
	if err := g.Wait(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := finishIndexSections(ctx, f, o, h, symbols, postings, postCount); err != nil {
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

const sectionReadBytes = 16 << 20

func finishIndexSections(ctx context.Context, f *os.File, o *remoteObject, h *mappedHeader, symbols, postings *indexCursor, postCount uint32) error {
	file, err := fileutil.OpenMmapFile(f.Name())
	if err != nil {
		return err
	}
	defer file.Close()
	symBytes, postBytes, _ := sectionSize(h)
	postStart := sectionsFixed + symBytes
	offsetStart := postStart + postBytes
	data := file.Bytes()
	symbolData, postingData := data[sectionsFixed:postStart], data[postStart:offsetStart]
	if err := verifySectionBytes(ctx, o, symbols.end, h.SymbolCount, symbolData); err != nil {
		return err
	}
	if err := verifySectionBytes(ctx, o, postings.end, postCount, postingData); err != nil {
		return err
	}
	c := indexCursor{ctx: ctx, object: o, pos: symbols.pos, end: symbols.end, buf: symbolData}
	offsets := bufio.NewWriterSize(io.NewOffsetWriter(f, offsetStart), 128<<10)
	var word [4]byte
	for ref := uint32(0); ref < h.SymbolCount; ref++ {
		if ref%symbolStride == 0 && c.pos != h.symbolOffset(ref/symbolStride) {
			return errSparseHeader
		}
		if ref%4096 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		binary.LittleEndian.PutUint32(word[:], uint32(c.pos-symbols.pos))
		if _, err := offsets.Write(word[:]); err != nil {
			return err
		}
		if _, err := c.str(); err != nil {
			return err
		}
	}
	if c.pos != c.end {
		return errSparseHeader
	}
	return offsets.Flush()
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
		n := min(len(data), sectionReadBytes)
		crc = crc32.Update(crc, crcTable, data[:n])
		data = data[n:]
	}
	if binary.BigEndian.Uint32(want) != crc {
		return errors.New("index section checksum mismatch")
	}
	return nil
}
