package v2part

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"sync"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/sstable"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
)

// PinnedPart retains a verified immutable SST independently of its pathname.
// The owner must wait for all readers before closing it.
type PinnedPart struct {
	file *os.File
	desc Descriptor
	head Header

	// Metric range scans on the same immutable inode share a table reader.
	// Iterators and their bounds remain local to each scan.
	metricMu    sync.Mutex
	metricTable *sstable.Reader
}

type borrowedPartFile struct{ *os.File }

func (borrowedPartFile) Close() error { return nil }

// Pin verifies the descriptor, complete file digest and physical SST bounds.
// Subsequent readers scan the same inode using positional reads or a mapping.
func Pin(ctx context.Context, root *os.Root, name string, d Descriptor) (_ *PinnedPart, err error) {
	if err := d.Validate(); err != nil {
		return nil, err
	}
	st, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() {
		return nil, errors.New("pinned part must be a regular file")
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, f.Close())
		}
	}()
	n, sum, err := fingerprint(ctx, f)
	if err != nil {
		return nil, err
	}
	if n != d.Bytes || sum != d.SHA256 {
		return nil, ErrDigestMismatch
	}
	head, err := inspectFile(ctx, borrowedPartFile{f}, Header{Bytes: n, SHA256: sum}, &d, ReadPortable, nil)
	if err != nil {
		return nil, err
	}
	return &PinnedPart{file: f, desc: d, head: head}, nil
}

// Header reports the verified physical file inventory.
func (p *PinnedPart) Header() Header { return p.head }

// Scan visits logical rows, expanding dense runs through the portable part
// decoder. Callback bytes are valid only until the callback returns.
func (p *PinnedPart) Scan(ctx context.Context, visit func(Row) error) error {
	if visit == nil {
		return errors.New("part scan requires a row visitor")
	}
	return p.ScanArchive(ctx, func(row ArchiveRow) error { return visit(row.Row) })
}

// ScanArchive exposes the replay marker when merging with another L0 view.
// Callback bytes are valid only until the callback returns.
func (p *PinnedPart) ScanArchive(ctx context.Context, visit func(ArchiveRow) error) error {
	if visit == nil {
		return errors.New("part scan requires a row visitor")
	}
	mode := ReadPortable
	decode := func(_ Key, row Row) error { return visit(ArchiveRow{Row: row}) }
	if p.desc.Encoding == DenseEncoding {
		mode = ReadAuto
		decode = denseVisitor(ctx, visit)
	}
	head := Header{Bytes: p.head.Bytes, SHA256: p.head.SHA256}
	_, err := inspectFile(ctx, borrowedPartFile{p.file}, head, &p.desc, mode, decode)
	return err
}

// A metric scan can decode a whole dense run to return just a few slots.
// Retain the bounded, pointer-free decode buffer across short scans.
var metricDenseScratch = sync.Pool{New: func() any { return new([]denseRecord) }}

// PackedMetric identifies one admitted metric within the part's group.
type PackedMetric struct {
	VShard uint16
	Local  uint32
}

// ScanPackedArchive visits only metrics in the inclusive packed ID range.
// The pinned file's digest and outer bounds were verified at open. Seek starts
// at the first key of a metric, so it never skips an overlapping dense run.
func (p *PinnedPart) ScanPackedArchive(ctx context.Context, first, last PackedMetric, visit func(ArchiveRow) error) error {
	lo, err := p.packedKey(first, 0, 0)
	if err != nil {
		return err
	}
	hi, err := p.packedKey(last, MetadataArchive, math.MaxUint32)
	if err != nil {
		return err
	}
	return p.scanPacked(ctx, lo, lo, hi, false, visit)
}

// SlotRange is a half-open range of physical slots in one archive.
type SlotRange struct{ From, Until int64 }

// ScanPackedMetricArchive visits only the specified slots of one archive.
// Start with the preceding dense run when it can overlap the requested slots.
func (p *PinnedPart) ScanPackedMetricArchive(ctx context.Context, metric PackedMetric, archive uint32, slots SlotRange, visit func(ArchiveRow) error) error {
	if visit == nil || archive == MetadataArchive || slots.From < 0 || slots.Until <= slots.From {
		return errors.New("invalid packed archive slot range")
	}
	start, err := p.packedKey(metric, archive, 0)
	if err != nil {
		return err
	}
	lo, err := p.packedKey(metric, archive, slots.From)
	if err != nil {
		return err
	}
	hi, err := p.packedKey(metric, archive, slots.Until)
	if err != nil {
		return err
	}
	return p.scanPacked(ctx, start, lo, hi, true, func(row ArchiveRow) error {
		tail := row.Key[len(row.Key)-partsformat.IDKeyTail:]
		slot := int64(binary.BigEndian.Uint32(tail[1:]))
		if tail[0] != byte(archive) || slot < slots.From || slot >= slots.Until {
			return nil
		}
		return visit(row)
	})
}

func (p *PinnedPart) packedKey(metric PackedMetric, archive uint32, slot int64) ([]byte, error) {
	scope := p.desc.Scope
	return partsformat.Encode(Key{
		Group: scope.Group, VShard: metric.VShard, Partition: scope.Partition,
		Part: scope.Part, ByID: true, Local: metric.Local, Archive: archive, BlockStart: slot,
	})
}

func (p *PinnedPart) scanPacked(ctx context.Context, start, lo, hi []byte, reuseTable bool, visit func(ArchiveRow) error) (err error) {
	if p.desc.DictionarySHA256 == "" || visit == nil {
		return errors.New("bounded archive scan requires a packed part and row visitor")
	}
	if bytes.Compare(lo, hi) >= 0 {
		return errors.New("inverted packed metric range")
	}
	if bytes.Compare(hi, p.desc.FirstKey) <= 0 || bytes.Compare(start, p.desc.LastKey) > 0 {
		return ctx.Err()
	}
	mode := ReadPortable
	decode := func(_ Key, row Row) error { return visit(ArchiveRow{Row: row}) }
	if p.desc.Encoding == DenseEncoding {
		mode = ReadAuto
		if reuseTable {
			scratch := metricDenseScratch.Get().(*[]denseRecord)
			defer metricDenseScratch.Put(scratch)
			decode = denseVisitorWithScratch(ctx, visit, scratch)
		} else {
			decode = denseVisitor(ctx, visit)
		}
	}
	var reader *sstable.Reader
	if reuseTable {
		reader, err = p.metricReader(mode)
	} else {
		reader, err = openPartTable(borrowedPartFile{p.file}, p.head.Bytes, mode)
	}
	if err != nil {
		return err
	}
	if !reuseTable {
		defer func() { err = errors.Join(err, reader.Close()) }()
	}
	if p.desc.Encoding != DenseEncoding {
		start = lo
	}
	it, err := reader.NewIter(start, hi)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	key, lazy := it.SeekGE(lo, 0)
	if bytes.Compare(start, lo) < 0 {
		if prev, value := it.SeekLT(lo, 0); prev != nil {
			key, lazy = prev, value
		} else {
			key, lazy = it.SeekGE(lo, 0)
		}
	}
	var previous []byte
	for ; key != nil; key, lazy = it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		k, err := decodeInternalKey(key)
		if err != nil {
			return err
		}
		if !p.desc.contains(k) || bytes.Compare(previous, key.UserKey) >= 0 {
			return errors.New("mixed or unsorted packed archive keys")
		}
		value, _, err := lazy.Value(nil)
		if err != nil {
			return err
		}
		if err := decode(k, Row{Key: key.UserKey, Value: value}); err != nil {
			return err
		}
		previous = append(previous[:0], key.UserKey...)
	}
	return it.Error()
}

const (
	metricTableCacheBytes  = 1 << 20
	metricTableCacheShards = 4
)

// Share the budget across all pinned metric readers in this process.
// Pebble assigns each reader a separate cache ID, so a replacement table
// cannot see blocks from an older pin at the same path.
var metricTableCache = sync.OnceValue(func() *pebble.Cache {
	return pebble.NewCacheWithShards(metricTableCacheBytes, metricTableCacheShards)
})

func (p *PinnedPart) metricReader(mode ReadMode) (*sstable.Reader, error) {
	p.metricMu.Lock()
	defer p.metricMu.Unlock()
	if p.metricTable == nil {
		reader, err := openPartTableWithOptions(borrowedPartFile{p.file}, p.head.Bytes, mode,
			sstable.ReaderOptions{Cache: metricTableCache()})
		if err != nil {
			return nil, err
		}
		p.metricTable = reader
	}
	return p.metricTable, nil
}

// CopyTo reads the exact encoded bytes through the retained descriptor.
func (p *PinnedPart) CopyTo(ctx context.Context, dst io.Writer) error {
	reader := io.NewSectionReader(p.file, 0, int64(p.head.Bytes))
	buf := make([]byte, 128<<10)
	var remaining = int64(p.head.Bytes)
	for remaining > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := io.ReadFull(reader, buf[:min(int64(len(buf)), remaining)])
		if err != nil {
			return err
		}
		if written, err := dst.Write(buf[:n]); err != nil {
			return err
		} else if written != n {
			return io.ErrShortWrite
		}
		remaining -= int64(n)
	}
	return nil
}

func (p *PinnedPart) Close() error {
	if p.metricTable == nil {
		return p.file.Close()
	}
	err := p.metricTable.Close()
	p.metricTable = nil
	return errors.Join(err, p.file.Close())
}
