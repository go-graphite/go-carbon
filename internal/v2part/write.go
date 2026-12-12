package v2part

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"os"

	"github.com/cockroachdb/pebble/sstable"
)

// Row contains the encoded GCP3 key and a producer-defined value.
type Row struct {
	Key, Value []byte
}

// Write creates and syncs a singleton SST at an unused path in root. Rows are
// strictly increasing and in the descriptor's scope. Write fills in the file
// fingerprint, key range and row/name counts. The caller publishes the SST
// and descriptor together.
func Write(ctx context.Context, root *os.Root, name string, d Descriptor, rows []Row) (_ Descriptor, err error) {
	if d.Version != SchemaVersion || d.KeyVersion != KeyVersion || d.Encoding == DenseEncoding || len(rows) == 0 {
		return Descriptor{}, errors.New("expected nonempty singleton part")
	}
	if err := d.validateMetadata(); err != nil {
		return Descriptor{}, err
	}
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return Descriptor{}, err
	}
	out := &fileWritable{f, bufio.NewWriterSize(f, 64<<10)}
	w := sstable.NewWriter(out, sstable.WriterOptions{
		Compression: sstable.SnappyCompression,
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
	d.Coverage.Names = 0
	var lastName ID
	for i, row := range rows {
		if err := ctx.Err(); err != nil {
			return Descriptor{}, err
		}
		k, err := Decode(row.Key)
		if err != nil {
			return Descriptor{}, err
		}
		if !d.Scope.contains(k) || (i > 0 && bytes.Compare(rows[i-1].Key, row.Key) >= 0) {
			return Descriptor{}, errors.New("unsorted or foreign part key")
		}
		if k.Metric != lastName {
			d.Coverage.Names++
			lastName = k.Metric
		}
		if err := w.Set(row.Key, row.Value); err != nil {
			return Descriptor{}, err
		}
	}
	err = w.Close()
	closed = true
	if err != nil {
		return Descriptor{}, err
	}
	d.FirstKey = bytes.Clone(rows[0].Key)
	d.LastKey = bytes.Clone(rows[len(rows)-1].Key)
	d.Coverage.Records = uint64(len(rows))
	d.Bytes, d.SHA256, err = FingerprintFile(ctx, root, name)
	if err != nil {
		return Descriptor{}, err
	}
	return d, d.Validate()
}

// fileWritable lets the Pebble writer use an exclusively opened os.Root file.
type fileWritable struct {
	file *os.File
	buf  *bufio.Writer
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
	if err == nil {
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
