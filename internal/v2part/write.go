package v2part

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"os"

	"github.com/cockroachdb/pebble/sstable"
)

// Row contains the encoded part key and a producer-defined value.
type Row struct {
	Key, Value []byte
}

// Write creates and syncs a singleton SST at an unused path in root. Rows are
// strictly increasing and in the descriptor's scope. Write fills in the file
// fingerprint, key range and row/name counts. The caller publishes the SST
// and descriptor together.
func Write(ctx context.Context, root *os.Root, name string, d Descriptor, rows []Row) (_ Descriptor, err error) {
	if !d.validKeyFormat() || d.Encoding == DenseEncoding || len(rows) == 0 {
		return Descriptor{}, errors.New("expected nonempty singleton part")
	}
	return writePart(ctx, root, name, d, rows, sstable.SnappyCompression)
}

// StageDense packs a sorted singleton stream into bounded runs in a private
// staging directory. The caller must sync the SST before publishing it.
// Descriptor coverage counts physical SST rows.
func StageDense(ctx context.Context, root *os.Root, name string, d Descriptor, rows []Row) (Descriptor, error) {
	if !d.validKeyFormat() || d.Encoding != DenseEncoding || len(rows) == 0 {
		return Descriptor{}, errors.New("expected nonempty dense part")
	}
	return writePart(ctx, root, name, d, rows, sstable.ZstdCompression)
}

func writePart(ctx context.Context, root *os.Root, name string, d Descriptor, rows []Row, compression sstable.Compression) (_ Descriptor, err error) {
	if err := d.validateMetadata(); err != nil {
		return Descriptor{}, err
	}
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return Descriptor{}, err
	}
	dense := d.Encoding == DenseEncoding
	out := &fileWritable{file: f, buf: bufio.NewWriterSize(f, 64<<10), sync: !dense}
	w := sstable.NewWriter(out, sstable.WriterOptions{
		Compression: compression,
		TableFormat: sstable.TableFormatRocksDBv2,
	})
	closed := false
	defer func() {
		if err != nil {
			if !closed {
				out.Abort()
				_ = w.Close() // release SST buffers
			}
			err = errors.Join(err, root.Remove(name))
		}
	}()
	d.Coverage.Names, d.Coverage.Records = 0, 0
	d.FirstKey, d.LastKey = bytes.Clone(rows[0].Key), nil
	var run densePacker
	var lastKey Key
	emit := func(key, value []byte) error {
		if err := w.Set(key, value); err != nil {
			return err
		}
		d.LastKey = key
		d.Coverage.Records++
		return nil
	}
	for i, row := range rows {
		if err := ctx.Err(); err != nil {
			return Descriptor{}, err
		}
		k, err := Decode(row.Key)
		if err != nil {
			return Descriptor{}, err
		}
		if !d.contains(k) || (i > 0 && bytes.Compare(rows[i-1].Key, row.Key) >= 0) {
			return Descriptor{}, errors.New("unsorted or foreign part key")
		}
		if i == 0 || !sameMetric(k, lastKey) {
			d.Coverage.Names++
			lastKey = k
		}
		if dense {
			err = run.add(k, row, emit)
		} else {
			err = emit(row.Key, row.Value)
		}
		if err != nil {
			return Descriptor{}, err
		}
	}
	if err := run.flush(emit); err != nil {
		return Descriptor{}, err
	}
	err = w.Close()
	closed = true
	if err != nil {
		return Descriptor{}, err
	}
	d.LastKey = bytes.Clone(d.LastKey)
	d.Bytes, d.SHA256, err = FingerprintFile(ctx, root, name)
	if err != nil {
		return Descriptor{}, err
	}
	return d, d.Validate()
}

// The scope is checked separately. Dense group parts can span many shards.
func sameMetric(a, b Key) bool {
	return a.VShard == b.VShard && a.Metric == b.Metric && a.Local == b.Local
}

type densePacker struct {
	first, encoded []byte
	key            Key
	records        []denseRecord
	table          []uint64
}

func (p *densePacker) add(k Key, row Row, emit func([]byte, []byte) error) error {
	if k.Ordinal != 0 || (k.Archive == MetadataArchive && k.BlockStart != 0) {
		return errors.New("noncanonical dense key")
	}
	if len(p.records) == maxDenseSlots || !sameMetric(k, p.key) || k.Archive != p.key.Archive {
		if err := p.flush(emit); err != nil {
			return err
		}
	}
	if k.Archive == MetadataArchive {
		return emit(row.Key, row.Value)
	}
	r, err := decodeSingleton(k.BlockStart, row.Value)
	if err != nil {
		return err
	}
	if len(p.records) == 0 {
		p.key, p.first = k, row.Key
	}
	p.records = append(p.records, r)
	return nil
}

func (p *densePacker) flush(emit func([]byte, []byte) error) error {
	if len(p.records) == 0 {
		return nil
	}
	p.encoded = appendDenseRun(p.encoded[:0], p.records, &p.table)
	p.records = p.records[:0]
	return emit(p.first, p.encoded)
}

// fileWritable lets the Pebble writer use an exclusively opened os.Root file.
type fileWritable struct {
	file *os.File
	buf  *bufio.Writer
	sync bool
}

func (w *fileWritable) Write(p []byte) error {
	if w.file == nil {
		return os.ErrClosed
	}
	_, err := w.buf.Write(p)
	return err
}

func (w *fileWritable) Finish() error {
	if w.file == nil {
		return os.ErrClosed
	}
	err := w.buf.Flush()
	if err == nil && w.sync {
		err = w.file.Sync()
	}
	err = errors.Join(err, w.file.Close())
	w.file = nil
	return err
}

func (w *fileWritable) Abort() {
	if w.file != nil {
		_ = w.file.Close()
		w.file = nil
	}
}
