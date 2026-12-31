package v2part

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"hash"
	"io"
	"os"
	"slices"
	"sync"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/go-graphite/go-carbon/internal/filestamp"
)

// Writer accepts strictly sorted GCP3 SET records in exactly one scope. It owns
// a new, exclusively created staging path; Close syncs it, Abort removes it.
// The caller owns directory syncing, pinning, installation and publication.
type Writer struct {
	path    string
	decoder keyDecoder
	spec    Spec
	out     *hashedOutput
	sst     interface {
		Set([]byte, []byte) error
		Close() error
	}
	// generation is the dictionary generation of an ID-keyed writer; 0 for
	// name keys (see DenseWriter.IDKeyed).
	generation     uint64
	first, last    []byte
	lastName       Key
	names, records uint64
	err            error
	closed         bool
}
type hashedOutput struct {
	f        *os.File
	buf      *bufio.Writer
	h        hash.Hash
	n        uint64
	limit    uint64
	aborted  bool
	released bool
}

var ErrPartSizeLimit = errors.New("sealed part byte limit exceeded")

var partOutputBuffers = sync.Pool{New: func() any { return bufio.NewWriterSize(io.Discard, 256<<10) }}

func (o *hashedOutput) release() {
	if !o.released {
		o.released = true
		o.buf.Reset(io.Discard)
		partOutputBuffers.Put(o.buf)
	}
}

func (o *hashedOutput) Write(b []byte) error {
	if o.aborted {
		return io.ErrClosedPipe
	}
	if o.limit != 0 && (o.n > o.limit || uint64(len(b)) > o.limit-o.n) {
		return ErrPartSizeLimit
	}
	n, err := o.buf.Write(b)
	_, _ = o.h.Write(b[:n])
	o.n += uint64(n)
	return err
}
func (o *hashedOutput) Finish() error {
	defer o.release()
	if o.aborted {
		return io.ErrClosedPipe
	}
	err := o.buf.Flush()
	if err == nil {
		err = o.f.Sync()
	}
	return errors.Join(err, o.f.Close())
}
func (o *hashedOutput) Abort() {
	if !o.aborted {
		o.aborted = true
		_ = o.f.Close()
		o.release()
	}
}

func NewWriter(path string, spec Spec) (*Writer, error) {
	if err := validateSpec(spec); err != nil {
		return nil, err
	}
	policies, err := canonicalPolicies(spec.Policies)
	if err != nil {
		return nil, err
	}
	RegisterPolicies(policies)
	spec.Policies = policies
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	buffer := partOutputBuffers.Get().(*bufio.Writer)
	buffer.Reset(f)
	out := &hashedOutput{f: f, buf: buffer, h: sha256.New()}
	if spec.Encoding == DenseEncoding {
		table, err := newDenseSSTWriter(out)
		if err != nil {
			out.Abort()
			_ = os.Remove(path)
			return nil, err
		}
		return &Writer{path: path, spec: spec, out: out, sst: table}, nil
	}
	// Match core's current default SST container, so ingestion needs no DB
	// format ratchet. GCP3 is the key schema, independent of SST container.
	opts := sstable.WriterOptions{Compression: sstable.SnappyCompression, TableFormat: sstable.TableFormatRocksDBv2}
	return &Writer{path: path, spec: spec, out: out, sst: sstable.NewWriter(out, opts)}, nil
}

func (w *Writer) Set(k Key, value []byte) error {
	key, err := Encode(k)
	if err != nil {
		w.err = errors.Join(w.err, err)
		return w.err
	}
	return w.SetEncoded(key, value)
}
func (w *Writer) SetEncoded(key, value []byte) error {
	if w.closed {
		return io.ErrClosedPipe
	}
	if w.err != nil {
		return w.err
	}
	k, err := w.decoder.decode(key)
	if err != nil {
		w.err = err
		return err
	}
	return w.setDecoded(key, k, value)
}

// setDecoded is internal: key must have been validated by the owning writer.
func (w *Writer) setDecoded(key []byte, k Key, value []byte) error {
	var err error
	if !w.spec.Scope.contains(k) || (w.records > 0 && bytes.Compare(w.last, key) >= 0) {
		err = errors.New("unsorted or foreign part key")
	} else if k.ByID != (w.generation != 0) {
		err = errors.New("part key generation does not match the writer")
	}
	if err == nil && !hasArchive(w.spec.Policies, k.Archive) {
		err = errors.New("archive policy missing")
	}
	if err == nil {
		err = w.sst.Set(key, value)
	}
	if err != nil {
		w.err = err
		return err
	}
	if w.records == 0 {
		w.first = bytes.Clone(key)
	}
	if w.records == 0 || !SameMetric(w.lastName, k) {
		w.names++
		w.lastName = k
	}
	w.last = append(w.last[:0], key...)
	w.records++
	return nil
}
func hasArchive(policies []ArchivePolicy, archive uint32) bool {
	if archive == MetadataArchive {
		return true
	}
	for _, p := range policies {
		if p.Archive == archive {
			return true
		}
	}
	return false
}
func (w *Writer) Abort() error {
	if w.closed {
		return nil
	}
	w.closed = true
	w.out.Abort()
	_ = w.sst.Close() // release SST buffers/queues even when the staged file is discarded
	return os.Remove(w.path)
}
func (w *Writer) Close() (Descriptor, error) {
	if w.closed {
		return Descriptor{}, io.ErrClosedPipe
	}
	if w.err != nil || w.records == 0 {
		err := w.err
		if err == nil {
			err = errors.New("empty part")
		}
		return Descriptor{}, errors.Join(err, w.Abort())
	}
	err := w.sst.Close()
	w.closed = true
	if err != nil {
		return Descriptor{}, errors.Join(err, os.Remove(w.path))
	}
	d := w.spec.Descriptor()
	d.Version, d.KeyVersion = SchemaVersion, KeyVersion
	d.Bytes, d.FirstKey, d.LastKey = w.out.n, w.first, w.last
	d.Coverage.Names, d.Coverage.Records = w.names, w.records
	if w.spec.Encoding == DenseEncoding {
		d.Version = GroupFileVersion
	}
	if w.generation != 0 {
		d.Version, d.KeyVersion, d.DictGeneration = IDFileVersion, IDKeyVersion, w.generation
	}
	copy(d.SHA256[:], w.out.h.Sum(nil))
	return d, d.Validate()
}

// VerifyStream hashes bytes during copy without decoding a single metric. The
// destination is staging only until this succeeds and its owner syncs/installs
// it. An extra byte, truncation, context cancellation or checksum mismatch fails.
func VerifyStream(ctx context.Context, dst io.Writer, src io.Reader, d Descriptor) error {
	if err := d.Validate(); err != nil {
		return err
	}
	return verifyStream(ctx, dst, src, d)
}

func verifyStream(ctx context.Context, dst io.Writer, src io.Reader, d Descriptor) error {
	h := sha256.New()
	out := io.MultiWriter(dst, h)
	buf := make([]byte, 256<<10)
	var total uint64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := src.Read(buf)
		if n > 0 {
			if uint64(n) > d.Bytes-total {
				return errors.New("part exceeds declared size")
			}
			if _, e := out.Write(buf[:n]); e != nil {
				return e
			}
			total += uint64(n)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrNoProgress
		}
	}
	var sum Digest
	copy(sum[:], h.Sum(nil))
	if total != d.Bytes || sum != d.SHA256 {
		return errors.New("part size/checksum mismatch")
	}
	return nil
}

// Read visits borrowed encoded keys/values from a GCP3 SST and validates all
// records, including interior keys (checking only min/max is insufficient).
// A nil expected descriptor enables the one-way adapter for existing core SSTs;
// it still rejects mixed scopes, tombstones and nonzero internal sequences.
// With an expected descriptor, physical SHA256 is verified before callbacks.
func Read(ctx context.Context, path string, expected *Descriptor, visit func(Key, []byte) error) error {
	return read(ctx, path, expected, filestamp.Stamp{}, visit, nil, nil)
}

// ReadKeys verifies a portable part and walks its physical keys. This avoids
// decoding values or registering any archive policies during offline inspection.
func ReadKeys(ctx context.Context, path string, expected *Descriptor, visit func(Key) error) error {
	return read(ctx, path, expected, filestamp.Stamp{}, nil, visit, nil)
}

// ReadNameRecords verifies the file and walks its physical name-keyed records.
// A nonzero stamp identifies the file previously hashed against expected.SHA256.
// The callback receives the borrowed value, key suffix and first-record flag.
func ReadNameRecords(ctx context.Context, path string, expected Descriptor, stamp filestamp.Stamp, visit func(archive uint32, slot int64, ordinal uint32, value []byte, first bool) error) error {
	if expected.DictGeneration != 0 {
		return errors.New("expected a name-keyed part")
	}
	return read(ctx, path, &expected, stamp, nil, nil, visit)
}

// ReadNameRecordsFrom walks a staged name-keyed SST through a caller-supplied
// reader. The caller must bind all bytes read here to the transfer checksum.
func ReadNameRecordsFrom(ctx context.Context, file sstable.ReadableFile, expected Descriptor, visit func(uint32, int64, uint32, []byte, bool) error) (err error) {
	if expected.DictGeneration != 0 {
		return errors.Join(errors.New("expected a name-keyed part"), file.Close())
	}
	if err := expected.Validate(); err != nil {
		return errors.Join(err, file.Close())
	}
	r, err := openPartReader(file)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, r.Close()) }()
	return scanPartRecords(ctx, r, &expected, nil, nil, visit)
}

func openPartReader(file sstable.ReadableFile) (*sstable.Reader, error) {
	readable, err := sstable.NewSimpleReadable(file)
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return sstable.NewReader(readable, sstable.ReaderOptions{})
}

func read(ctx context.Context, path string, expected *Descriptor, stamp filestamp.Stamp, visit func(Key, []byte) error, visitKey func(Key) error, visitName func(uint32, int64, uint32, []byte, bool) error) (err error) {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	if expected != nil {
		validate := expected.Validate
		if visitKey != nil {
			validate = expected.validate
		}
		if err = validate(); err != nil {
			return errors.Join(err, f.Close())
		}
		if stamp == (filestamp.Stamp{}) {
			if err = verifyStream(ctx, io.Discard, f, *expected); err != nil {
				return errors.Join(err, f.Close())
			}
		} else {
			if uint64(stamp.Size) != expected.Bytes {
				return errors.Join(errors.New("part size differs from receipt"), f.Close())
			}
			if err = stamp.CheckReadOnly(f); err != nil {
				return errors.Join(err, f.Close())
			}
		}
	}
	var file sstable.ReadableFile = f
	if visitName != nil {
		file = &sequentialPartFile{File: f}
	}
	r, err := openPartReader(file)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, r.Close()) }()
	if stamp != (filestamp.Stamp{}) {
		defer func() {
			if err == nil {
				err = stamp.CheckReadOnly(f)
			}
		}()
	}
	return scanPartRecords(ctx, r, expected, visit, visitKey, visitName)
}

func scanPartRecords(ctx context.Context, r *sstable.Reader, expected *Descriptor, visit func(Key, []byte) error, visitKey func(Key) error, visitName func(uint32, int64, uint32, []byte, bool) error) (err error) {
	if r.Properties.NumRangeDeletions != 0 || r.Properties.NumRangeKeys() != 0 {
		return errors.New("range mutations in portable part")
	}
	// Pebble uses these scratch buffers for iterator blocks and skips
	// inserting them into its block cache. It still checks their trailers.
	var buffers sstable.BufferPool
	buffers.Init(4)
	defer buffers.Release()
	var bytesIterated uint64
	it, err := r.NewCompactionIter(&bytesIterated, sstable.TrivialReaderProvider{Reader: r}, &buffers)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	var scope Scope
	var first, last []byte
	var lastName Key
	var names, records uint64
	var shards []uint16
	var decoder keyDecoder
	for ik, value := it.First(); ik != nil; ik, value = it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if ik.Kind() != pebble.InternalKeyKindSet || ik.SeqNum() != 0 {
			return errors.New("non-SET or nonzero-sequence part record")
		}
		var k Key
		var e error
		newName := true
		previous, current := last, ik.UserKey
		end := len(last) - keyTail(false)
		switch {
		case visitName == nil:
			k, e = decoder.decode(ik.UserKey)
			newName = records == 0 || !SameMetric(lastName, k)
		case end > 0 && len(last) == len(ik.UserKey) && bytes.Equal(last[:end], ik.UserKey[:end]):
			// The preceding physical key already validated this identity.
			previous, current = last[end:], ik.UserKey[end:]
			k = decodeKeyTail(lastName, current)
			newName = false
		default:
			k, _, e = DecodeName(ik.UserKey, expected.Scope.Group)
		}
		if e != nil {
			return e
		}
		if records > 0 && k.ByID != lastName.ByID || expected != nil && k.ByID != (expected.DictGeneration != 0) || k.ByID && !IDKeys.Load() {
			return errors.New("mixed part key generations")
		}
		if records == 0 {
			scope = Scope{Group: k.Group, VShard: k.VShard, Partition: k.Partition, Part: k.Part}
			if expected != nil {
				scope = expected.Scope
			}
			first = bytes.Clone(ik.UserKey)
		}
		if !scope.contains(k) || (records > 0 && bytes.Compare(previous, current) >= 0) {
			return errors.New("mixed or unsorted part scope")
		}
		if expected != nil && !hasArchive(expected.Coverage.Policies, k.Archive) {
			return errors.New("record outside descriptor")
		}
		if newName {
			names++
			lastName = k
		}
		if expected != nil && len(expected.VShards) > 0 && (len(shards) == 0 || shards[len(shards)-1] != k.VShard) {
			shards = append(shards, k.VShard)
		}
		if visitName != nil && !newName {
			copy(previous, current) // The name prefix is already in last.
		} else {
			last = append(last[:0], ik.UserKey...)
		}
		records++
		if visitKey != nil {
			if e := visitKey(k); e != nil {
				return e
			}
			continue
		}
		data, _, e := value.Value(nil)
		if e != nil {
			return e
		}
		if visit != nil {
			if e = visitLogical(k, data, visit); e != nil {
				return e
			}
		}
		if visitName != nil {
			if e = visitName(k.Archive, k.BlockStart, k.Ordinal, data, newName); e != nil {
				return e
			}
		}
	}
	if err := it.Error(); err != nil {
		return err
	}
	if records == 0 {
		return errors.New("empty part SST")
	}
	if expected != nil && (names != expected.Coverage.Names || records != expected.Coverage.Records || !bytes.Equal(first, expected.FirstKey) || !bytes.Equal(last, expected.LastKey)) {
		return errors.New("part coverage count/key mismatch")
	}
	if expected != nil && len(expected.VShards) > 0 && !slices.Equal(shards, expected.VShards) {
		return errors.New("part vshard inventory mismatch")
	}
	return nil
}

const MaxMoveSSTTail = 4 << 20

// MoveSSTTail gets the size of the index and metadata following the point
// blocks in a portable RocksDBv2 table. Older or unfamiliar layouts use the
// ordinary whole-file transfer. The caller retains the file.
func MoveSSTTail(f *os.File, size int64) int {
	r, err := openPartReader(borrowedPartFile{f})
	if err != nil {
		return 0
	}
	defer r.Close()
	format, err := r.TableFormat()
	data := r.Properties.DataSize
	if err != nil || format != sstable.TableFormatRocksDBv2 || r.Properties.IndexPartitions != 0 ||
		r.Properties.NumRangeDeletions != 0 || r.Properties.NumRangeKeys() != 0 ||
		data == 0 || data >= uint64(size) {
		return 0
	}
	tail := size - int64(data)
	if tail < 53 || tail > MaxMoveSSTTail {
		return 0
	}
	return int(tail)
}

type borrowedPartFile struct{ *os.File }

func (borrowedPartFile) Close() error { return nil }

// sequentialPartFile batches adjacent Pebble reads on the already opened file.
// Pebble still decodes and checksums each block separately.
type sequentialPartFile struct {
	*os.File
	data  []byte
	start int64
}

func (f *sequentialPartFile) ReadAt(p []byte, off int64) (int, error) {
	const window = 128 << 10
	if len(p) > window {
		return f.File.ReadAt(p, off)
	}
	delta := off - f.start
	if delta >= 0 && delta <= int64(len(f.data)-len(p)) {
		return copy(p, f.data[delta:]), nil
	}
	if f.data == nil {
		f.data = make([]byte, window)
	}
	n, err := f.File.ReadAt(f.data[:window], off)
	f.start, f.data = off, f.data[:n]
	if n < len(p) {
		return copy(p, f.data), err
	}
	return copy(p, f.data), nil
}

// visitLogical visits a record as the logical stream: a run with a folded
// envelope is its run, then the envelope at the metric's envelope key.
// Descriptor coverage still counts physical records.
func visitLogical(k Key, data []byte, visit func(Key, []byte) error) error {
	if k.Archive == MetadataArchive {
		return visit(k, data)
	}
	envelope, run, err := SplitHeader(data)
	if err == nil {
		err = visit(k, run)
	}
	if err == nil && envelope != nil {
		err = visit(EnvelopeKey(k), envelope)
	}
	return err
}
