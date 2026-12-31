package v2part

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"slices"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/sstable"
)

var ErrDigestMismatch = errors.New("part size or SHA-256 differs from descriptor")

// Header is the identity and physical fingerprint found in an SST. Provenance
// belongs to its canonical sidecar and cannot be inferred from key bytes.
type Header struct {
	Scope   Scope
	Format  string
	Bytes   uint64
	SHA256  Digest
	Records uint64
}

// Inspect opens one immutable SST read-only. With a descriptor it verifies the
// physical file and checks its key boundaries and record count. Legacy SSTs
// have no expected digest, so every key is checked for a single scope and the
// digest is reported as an observation. Neither path interprets values.
func Inspect(ctx context.Context, root *os.Root, name string, expected *Descriptor) (h Header, err error) {
	return inspect(ctx, root, name, expected, ReadPortable, nil)
}

// Scan checks a singleton part against its descriptor and visits every row in
// key order. The key and value are borrowed until the visitor returns.
func Scan(ctx context.Context, root *os.Root, name string, expected Descriptor, visit func(Row) error) (Header, error) {
	if expected.Encoding == DenseEncoding || visit == nil {
		return Header{}, errors.New("scan requires a singleton part and row visitor")
	}
	return inspect(ctx, root, name, &expected, ReadPortable, func(_ Key, row Row) error {
		return visit(row)
	})
}

func inspect(ctx context.Context, root *os.Root, name string, expected *Descriptor, mode ReadMode, visit func(Key, Row) error) (h Header, err error) {
	if expected != nil {
		if err := expected.Validate(); err != nil {
			return h, err
		}
	}
	f, err := root.Open(name)
	if err != nil {
		return h, err
	}
	h.Bytes, h.SHA256, err = fingerprint(ctx, f)
	if err != nil {
		return h, errors.Join(err, f.Close())
	}
	if expected != nil && (h.Bytes != expected.Bytes || h.SHA256 != expected.SHA256) {
		return h, errors.Join(ErrDigestMismatch, f.Close())
	}
	return inspectFile(ctx, f, h, expected, mode, visit)
}

// partFile is either an owned file or a borrowed pin. Closing a reader always
// releases its mapping, and only an owned file closes the underlying inode.
type partFile interface {
	sstable.ReadableFile
	Fd() uintptr
}

func openPartTable(f partFile, size uint64, mode ReadMode) (*sstable.Reader, error) {
	return openPartTableWithOptions(f, size, mode, sstable.ReaderOptions{})
}

func openPartTableWithOptions(f partFile, size uint64, mode ReadMode, options sstable.ReaderOptions) (*sstable.Reader, error) {
	var file sstable.ReadableFile = f
	if mode == ReadMmap || (mode == ReadAuto && mmapDense) {
		mapped, mapErr := openMappedPart(f, size)
		if mapErr == nil {
			file = mapped
		} else if mode == ReadMmap {
			return nil, errors.Join(mapErr, f.Close())
		}
	}
	readable, err := sstable.NewSimpleReadable(file)
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return sstable.NewReader(readable, options)
}

func inspectFile(ctx context.Context, f partFile, h Header, expected *Descriptor, mode ReadMode, visit func(Key, Row) error) (_ Header, err error) {
	r, err := openPartTable(f, h.Bytes, mode)
	if err != nil {
		return h, err
	}
	defer func() { err = errors.Join(err, r.Close()) }()
	format, err := r.TableFormat()
	if err != nil {
		return h, err
	}
	h.Format = format.String()
	if p := r.Properties; p.NumDeletions != 0 || p.NumRangeKeys() != 0 || p.NumMergeOperands != 0 {
		return h, errors.New("mutations in portable part")
	}
	it, err := r.NewIter(nil, nil)
	if err != nil {
		return h, err
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	first, _ := it.First()
	if first == nil && it.Error() != nil {
		return h, it.Error()
	}
	k, err := decodeInternalKey(first)
	if err != nil {
		return h, err
	}
	if expected != nil && visit == nil {
		if !bytes.Equal(first.UserKey, expected.FirstKey) {
			return h, errors.New("first SST key differs from descriptor")
		}
		last, _ := it.Last()
		if err := it.Error(); err != nil {
			return h, err
		}
		if _, err := decodeInternalKey(last); err != nil {
			return h, err
		}
		if !bytes.Equal(last.UserKey, expected.LastKey) || r.Properties.NumEntries != expected.Coverage.Records {
			return h, errors.New("last SST key or record count differs from descriptor")
		}
		h.Scope, h.Records = expected.Scope, r.Properties.NumEntries
		return h, nil
	}

	h.Scope = Scope{Group: k.Group, VShard: k.VShard, Partition: k.Partition, Part: k.Part}
	if visit != nil {
		return scanRows(ctx, h, it, expected, visit)
	}
	if k.ByID || h.Scope.Part == (PartID{}) {
		return h, errors.New("missing legacy part ID")
	}
	h.Records = 1
	previous := bytes.Clone(first.UserKey)
	for next, _ := it.Next(); next != nil; next, _ = it.Next() {
		if err := ctx.Err(); err != nil {
			return h, err
		}
		k, err := decodeInternalKey(next)
		if err != nil {
			return h, err
		}
		if !h.Scope.contains(k) || bytes.Compare(previous, next.UserKey) >= 0 {
			return h, errors.New("mixed or unsorted legacy part scope")
		}
		previous = append(previous[:0], next.UserKey...)
		h.Records++
	}
	return h, it.Error()
}

func scanRows(ctx context.Context, h Header, it sstable.Iterator, expected *Descriptor, visit func(Key, Row) error) (Header, error) {
	dense := expected.Encoding == DenseEncoding
	if dense {
		h.Scope = expected.Scope
	} else if h.Scope != expected.Scope {
		return h, errors.New("SST scope differs from descriptor")
	}
	var previous []byte
	var lastKey Key
	var names uint64
	var shards []uint16
	for key, lazy := it.First(); key != nil; key, lazy = it.Next() {
		if err := ctx.Err(); err != nil {
			return h, err
		}
		k, err := decodeInternalKey(key)
		if err != nil {
			return h, err
		}
		if !expected.contains(k) || bytes.Compare(previous, key.UserKey) >= 0 {
			return h, errors.New("mixed or unsorted part scope")
		}
		if h.Records == 0 && !bytes.Equal(key.UserKey, expected.FirstKey) {
			return h, errors.New("first SST key differs from descriptor")
		}
		value, _, err := lazy.Value(nil)
		if err != nil {
			return h, err
		}
		if dense {
			if names == 0 || !sameMetric(k, lastKey) {
				names++
				lastKey = k
			}
			if len(expected.VShards) > 0 && (len(shards) == 0 || shards[len(shards)-1] != k.VShard) {
				shards = append(shards, k.VShard)
			}
		}
		if err := visit(k, Row{Key: key.UserKey, Value: value}); err != nil {
			return h, err
		}
		previous = append(previous[:0], key.UserKey...)
		h.Records++
	}
	if err := it.Error(); err != nil {
		return h, err
	}
	if !bytes.Equal(previous, expected.LastKey) || h.Records != expected.Coverage.Records {
		return h, errors.New("last SST key or record count differs from descriptor")
	}
	if dense && (names != expected.Coverage.Names || !slices.Equal(shards, expected.VShards)) {
		return h, errors.New("dense name or shard inventory differs from descriptor")
	}
	return h, nil
}

func decodeInternalKey(key *sstable.InternalKey) (Key, error) {
	if key == nil {
		return Key{}, errors.New("empty portable part")
	}
	if key.Kind() != pebble.InternalKeyKindSet || key.SeqNum() != 0 {
		return Key{}, errors.New("non-SET or nonzero-sequence part record")
	}
	return Decode(key.UserKey)
}

// FingerprintFile hashes one immutable regular file. It opens it read-only and
// checks cancellation between reads, without allocating space for the file.
func FingerprintFile(ctx context.Context, root *os.Root, name string) (uint64, Digest, error) {
	f, err := root.Open(name)
	if err != nil {
		return 0, Digest{}, err
	}
	n, digest, err := fingerprint(ctx, f)
	return n, digest, errors.Join(err, f.Close())
}

func fingerprint(ctx context.Context, f *os.File) (uint64, Digest, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, Digest{}, err
	}
	if !info.Mode().IsRegular() {
		return 0, Digest{}, errors.New("part file is not regular")
	}
	h := sha256.New()
	src := io.NewSectionReader(f, 0, info.Size())
	buf := make([]byte, 256<<10)
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return uint64(total), Digest{}, err
		}
		n, err := src.Read(buf)
		if n > 0 {
			total += int64(n)
			_, _ = h.Write(buf[:n])
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return uint64(total), Digest{}, err
		}
	}
	if total != info.Size() {
		return uint64(total), Digest{}, io.ErrUnexpectedEOF
	}
	end, err := f.Stat()
	if err != nil {
		return uint64(total), Digest{}, err
	}
	if end.Size() != info.Size() || !end.ModTime().Equal(info.ModTime()) {
		return uint64(total), Digest{}, errors.New("part changed during digest verification")
	}
	return uint64(total), Digest(h.Sum(nil)), nil
}
