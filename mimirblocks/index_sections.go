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

type sectionsCache struct {
	dir       string
	remaining int64
}

func (c *sectionsCache) name(o *remoteObject) string {
	return filepath.Join(c.dir, cacheName(o.id)+sectionsExt)
}

func (c *sectionsCache) fits(h *mappedHeader) bool {
	symbolBytes := int64(0)
	if h.SymbolCount != 0 {
		symbolBytes = h.SymbolEnd - h.symbolOffset(0)
	}
	size := sectionsFixed + symbolBytes + h.TableEnd - (h.PostingsEnd + 8) + int64(h.SymbolCount)*4
	return size <= c.remaining && size <= int64(int(^uint(0)>>1))
}

func (c *sectionsCache) open(ctx context.Context, idx *sparseIndex) *indexSections {
	s, err := c.load(ctx, idx.object, idx.mappedHeader)
	if err != nil {
		// Treat bad or over-budget local files as a miss. Never modify a
		// mapped file in place, including when rebuilding after corruption.
		_ = os.Remove(c.name(idx.object))
		return nil
	}
	return s
}

func (c *sectionsCache) load(ctx context.Context, o *remoteObject, h *mappedHeader) (*indexSections, error) {
	name := c.name(o)
	info, err := os.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() < sectionsFixed || info.Size() > c.remaining ||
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
	c.remaining -= info.Size()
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

// sectionWriter captures the same source records the sparse builder checks.
// A cache write failure is local to this optional copy.
type sectionWriter struct {
	file              *os.File
	dir               string
	symbols, postings *io.OffsetWriter
	offsets           *bufio.Writer
	err               error
	symBase, size     int64
	header            [sectionsFixed]byte
	word              [4]byte
}

func (c *sectionsCache) writer(symbols, postings *indexCursor, count uint32) *sectionWriter {
	symBytes := symbols.end - symbols.pos
	postBytes := postings.end - postings.pos
	size := sectionsFixed + symBytes + postBytes + int64(count)*4
	if size > c.remaining || size > int64(int(^uint(0)>>1)) {
		return nil
	}
	f, err := os.CreateTemp(c.dir, ".header-tmp-")
	if err != nil {
		return nil
	}
	w := &sectionWriter{
		file: f, dir: c.dir, symBase: symbols.pos, size: size,
		symbols: io.NewOffsetWriter(f, sectionsFixed), postings: io.NewOffsetWriter(f, sectionsFixed+symBytes),
		offsets: bufio.NewWriterSize(io.NewOffsetWriter(f, sectionsFixed+symBytes+postBytes), 128<<10),
	}
	copy(w.header[:], sectionsMagic)
	binary.LittleEndian.PutUint64(w.header[8:], uint64(symBytes))
	binary.LittleEndian.PutUint64(w.header[16:], uint64(postBytes))
	binary.LittleEndian.PutUint64(w.header[24:], uint64(count))
	symbols.persist = func(b []byte) { w.write(w.symbols, b) }
	postings.persist = func(b []byte) { w.write(w.postings, b) }
	return w
}

func (w *sectionWriter) write(dst io.Writer, b []byte) {
	if w.err == nil {
		_, w.err = dst.Write(b)
	}
}

func (w *sectionWriter) symbol(pos int64) {
	if w.err == nil {
		binary.LittleEndian.PutUint32(w.word[:], uint32(pos-w.symBase))
		_, w.err = w.offsets.Write(w.word[:])
	}
}

func (w *sectionWriter) discard() {
	_ = w.file.Close()
	_ = os.Remove(w.file.Name())
}

func (w *sectionWriter) publish(ctx context.Context, o *remoteObject) {
	if w.err != nil || w.offsets.Flush() != nil {
		return
	}
	crc, err := sectionsCRC(ctx, w.file, w.size, w.header[:32], o)
	if err != nil {
		return
	}
	binary.LittleEndian.PutUint32(w.header[32:], crc)
	if _, err := w.file.WriteAt(w.header[:], 0); err != nil || w.file.Close() != nil {
		return
	}
	_ = os.Rename(w.file.Name(), filepath.Join(w.dir, cacheName(o.id)+sectionsExt))
}
