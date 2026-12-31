package v2core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/go-graphite/go-carbon/internal/partsformat"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/klauspost/compress/zstd"
)

// The first mount records whether the LSM holds any unbound archive rows.
// Subsequent local seals publish their rows outside the LSM. A legacy copy
// can add rows to the LSM, but always carries its own non-mount binding.
var mountOnlyLSMKey = []byte{255, 'V', '2', 'L', 0}
var mountNameIndexPrefix = []byte{255, 'V', '2', 'N', 0}
var mountIndexCRC = crc32.MakeTable(crc32.Castagnoli)

const (
	mountIndexChunkSize  = 256 << 10
	mountIndexFrameLimit = mountIndexChunkSize + 4<<10
)

var errMoveIndexTooLarge = errors.New("move name index exceeds descriptor limit")

// Only the donor snapshot writes an index. The descriptor companion is already
// content-addressed by the whole-part protocol, so the data SST stays linked.
func pinMoveDescriptor(ctx context.Context, stage, data, id string, size int64) (string, int64, error) {
	raw, err := os.ReadFile(stage)
	if err != nil {
		return "", 0, err
	}
	d, err := v2part.InspectDescriptor(raw)
	if err != nil || d.NameIndex.Bytes != 0 || d.DictGeneration != 0 || len(d.VShards) == 0 {
		return id, size, nil
	}
	if _, _, err := mountPolicy(d); err != nil {
		return id, size, nil
	}
	index, err := buildMoveNameIndex(ctx, data, d)
	if errors.Is(err, errMoveIndexTooLarge) {
		return id, size, nil
	}
	if err != nil {
		return "", 0, err
	}
	companion := v2part.MoveDescriptor(raw, index)
	if len(companion) == len(raw) {
		return id, size, nil
	}
	if err := os.Remove(stage); err != nil {
		return "", 0, err
	}
	f, err := os.OpenFile(stage, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return "", 0, err
	}
	_, err = f.Write(companion)
	if err == nil {
		err = f.Sync()
	}
	sum := sha256.Sum256(companion)
	return hex.EncodeToString(sum[:]), int64(len(companion)), errors.Join(err, f.Close())
}

func buildMoveNameIndex(ctx context.Context, data string, d v2part.Descriptor) ([]byte, error) {
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		return nil, err
	}
	defer encoder.Close()
	var index, frame []byte
	var names uint64
	flush := func(chunk []byte) error {
		start := len(index)
		index = binary.LittleEndian.AppendUint32(index, 0)
		index = encoder.EncodeAll(chunk, index)
		if len(index) > v2part.MaxDescriptorBytes {
			return errMoveIndexTooLarge
		}
		binary.LittleEndian.PutUint32(index[start:], uint32(len(index)-start-4))
		return nil
	}
	err = v2part.Read(ctx, data, &d, func(key v2part.Key, value []byte) error {
		if key.Archive != v2part.MetadataArchive {
			return nil
		}
		lifecycle, err := rollupNameLifecycle(value)
		if err != nil {
			return err
		}
		word := uint64(len(key.Metric)) << 1
		if lifecycle {
			word |= 1
		}
		frame = binary.AppendUvarint(frame, word)
		frame = append(frame, key.Metric...)
		consumed := 0
		for len(frame)-consumed >= mountIndexChunkSize {
			end := consumed + mountIndexChunkSize
			if err := flush(frame[consumed:end]); err != nil {
				return err
			}
			consumed = end
		}
		if consumed != 0 {
			frame = append(frame[:0], frame[consumed:]...)
		}
		names++
		return nil
	})
	if err != nil {
		return nil, err
	}
	if names != d.Coverage.Names {
		return nil, errors.New("move name index does not cover the part")
	}
	if len(frame) != 0 {
		if err := flush(frame); err != nil {
			return nil, err
		}
	}
	return index, nil
}

func rollupNameLifecycle(value []byte) (bool, error) {
	meta, _, err := decodeRollupMetadataHeader(value)
	return meta.Expired || meta.ResetOrder != 0 || meta.BaselineOrder != 0, err
}

// Copy the index into the same ingest as the hidden binding. It must remain
// visible in the snapshot after Pebble compacts the original data SST.
func copyMountNameIndex(ctx context.Context, w *sstable.Writer, path string, d v2part.Descriptor) (err error) {
	if d.NameIndex.File != (v2part.Digest{}) {
		return copyMoveNameIndex(ctx, w, filepath.Dir(path), d)
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	index := d.NameIndex
	reader := io.NewSectionReader(file, int64(index.Offset), int64(index.Bytes)+5)
	checksum := crc32.New(mountIndexCRC)
	prefix := partBinding(mountNameIndexPrefix, d.SHA256)
	key := binary.BigEndian.AppendUint64(bytes.Clone(prefix), 0)
	buffer := make([]byte, mountIndexChunkSize)
	for offset := uint64(0); offset < index.Bytes; {
		if err = ctx.Err(); err != nil {
			return err
		}
		chunk := buffer[:min(uint64(len(buffer)), index.Bytes-offset)]
		if _, err = io.ReadFull(reader, chunk); err != nil {
			return err
		}
		_, _ = checksum.Write(chunk)
		binary.BigEndian.PutUint64(key[len(prefix):], offset)
		if err = w.Set(key, chunk); err != nil {
			return err
		}
		offset += uint64(len(chunk))
	}
	var trailer [5]byte
	if _, err = io.ReadFull(reader, trailer[:]); err != nil {
		return err
	}
	_, _ = checksum.Write(trailer[:1])
	crc := checksum.Sum32()
	if trailer[0] != 0 || binary.LittleEndian.Uint32(trailer[1:]) != (crc>>15|crc<<17)+0xa282ead8 {
		return errors.New("invalid mounted name index checksum")
	}
	return nil
}

func copyMoveNameIndex(ctx context.Context, w *sstable.Writer, dir string, d v2part.Descriptor) (err error) {
	index := d.NameIndex
	file, err := os.Open(filepath.Join(dir, hex.EncodeToString(index.File[:])+".part"))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	raw, err := io.ReadAll(io.LimitReader(file, v2part.MaxDescriptorBytes+1))
	if err != nil {
		return err
	}
	if uint64(len(raw)) != index.Offset+index.Bytes || sha256.Sum256(raw) != index.File {
		return errors.New("invalid move name index checksum or size")
	}
	prefix := partBinding(mountNameIndexPrefix, d.SHA256)
	key := binary.BigEndian.AppendUint64(bytes.Clone(prefix), 0)
	for offset, data := uint64(0), raw[index.Offset:]; len(data) != 0; {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(data) < 4 {
			return errors.New("truncated move name index frame")
		}
		size := int(binary.LittleEndian.Uint32(data))
		if size <= 0 || size > mountIndexFrameLimit || size > len(data)-4 {
			return errors.New("invalid move name index frame size")
		}
		end := size + 4
		binary.BigEndian.PutUint64(key[len(prefix):], offset)
		if err := w.Set(key, data[4:end]); err != nil {
			return err
		}
		offset += uint64(end)
		data = data[end:]
	}
	return nil
}

// readIndexedMounts returns the descriptor-only directory when all LSM rows
// belong to mounts. Owners with older unbound rows or adopted copies use the
// existing copied path, which also handles their persisted move authorities.
func readIndexedMounts(snapshot *pebble.Snapshot) ([]*partImport, error) {
	_, closer, err := snapshot.Get(mountOnlyLSMKey)
	certified := err == nil
	if err != nil && !errors.Is(err, pebble.ErrNotFound) {
		return nil, err
	}
	if certified {
		if err = closer.Close(); err != nil {
			return nil, err
		}
	}
	it, err := snapshot.NewIter(&pebble.IterOptions{LowerBound: movePartPrefix, UpperBound: v2part.PrefixEnd(movePartPrefix)})
	if err != nil {
		return nil, err
	}
	defer it.Close()
	var mounts []*partImport
	for valid := it.First(); valid; valid = it.Next() {
		var binding partImport
		if err := json.Unmarshal(it.Value(), &binding); err != nil {
			return nil, err
		}
		if binding.Mount == "" {
			return nil, nil
		}
		d := binding.Descriptor
		k, err := mountCatalogKey(d)
		if err != nil {
			return nil, err
		}
		if !bytes.Equal(k, it.Key()) || binding.Version != 1 || binding.Dictionary != nil || len(d.VShards) == 0 ||
			d.DictGeneration != 0 || binding.Origin != (partOrigin{Class: CopiedPart, Incarnation: d.Source.Incarnation, Stream: d.Source.Stream}) {
			return nil, errors.New("invalid mounted descriptor binding")
		}
		if err := d.Validate(); err != nil {
			return nil, err
		}
		if !binding.Pending {
			mounts = append(mounts, &binding)
		}
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	if !certified && len(mounts) != 0 {
		// Pre-index stores lack the marker. Check only scope boundaries to
		// distinguish legacy live rows from imported rows.
		onlyMounts, err := lsmContainsOnlyMounts(snapshot)
		if err != nil || !onlyMounts {
			return nil, err
		}
	}
	return mounts, nil
}

func lsmContainsOnlyMounts(snapshot *pebble.Snapshot) (bool, error) {
	it, err := snapshot.NewIter(rollupScanBounds())
	if err != nil {
		return false, err
	}
	defer it.Close()
	mounts := make(map[v2part.Scope]bool)
	for valid := it.First(); valid; {
		key, err := v2part.DecodeKey(it.Key())
		if err != nil {
			return false, err
		}
		physical := v2part.Scope{Group: key.Group, Partition: key.Partition, Part: key.Part}
		if !mounts[physical] {
			binding, err := readPartImport(snapshot, key)
			if err != nil || binding == nil || binding.Mount == "" {
				return false, err
			}
			mounts[physical] = true
		}
		scope, err := partScopeKey(key)
		if err != nil {
			return false, err
		}
		valid = it.SeekGE(v2part.PrefixEnd(scope))
	}
	return true, it.Error()
}

func visitMountNameIndex(ctx context.Context, snapshot *pebble.Snapshot, d v2part.Descriptor, visit func([]byte, bool)) error {
	index := d.NameIndex
	if index.Bytes == 0 {
		return visitLegacyMountNames(ctx, snapshot, d, visit)
	}
	prefix := partBinding(mountNameIndexPrefix, d.SHA256)
	it, err := snapshot.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: v2part.PrefixEnd(prefix)})
	if err != nil {
		return err
	}
	defer it.Close()
	var scratch, decoded []byte
	var decoder *zstd.Decoder
	if index.File != (v2part.Digest{}) {
		decoder, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecodeAllCapLimit(true))
		if err != nil {
			return err
		}
		defer decoder.Close()
		decoded = make([]byte, 0, mountIndexChunkSize)
	}
	var offset, count uint64
	for valid := it.First(); valid; valid = it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		key, data := it.Key(), it.Value()
		if len(key) != len(prefix)+8 || binary.BigEndian.Uint64(key[len(prefix):]) != offset || offset >= index.Bytes {
			return errors.New("invalid mounted name index chunk")
		}
		if decoder != nil {
			width := uint64(len(data)) + 4
			if len(data) == 0 || len(data) > mountIndexFrameLimit || width > index.Bytes-offset {
				return errors.New("invalid mounted name index frame size")
			}
			offset += width
			decoded, err = decoder.DecodeAll(data, decoded[:0])
			if err != nil {
				return err
			}
			data = decoded
		} else {
			if uint64(len(data)) != min(mountIndexChunkSize, index.Bytes-offset) {
				return errors.New("invalid mounted name index chunk size")
			}
			offset += uint64(len(data))
		}
		if len(scratch) > 0 {
			data = append(scratch, data...)
		}
		for len(data) > 0 {
			word, header := binary.Uvarint(data)
			size := word >> 1
			if header < 0 || header > 0 && (size == 0 || size > partsformat.MaxNameBytes) {
				return errors.New("invalid mounted name index entry")
			}
			if header == 0 || size > uint64(len(data)-header) {
				break // a name crossing the chunk boundary
			}
			end := header + int(size)
			visit(data[header:end], word&1 != 0)
			count++
			data = data[end:]
		}
		scratch = append(scratch[:0], data...)
	}
	if offset != index.Bytes || count != d.Coverage.Names || len(scratch) != 0 {
		return errors.Join(it.Error(), errors.New("incomplete mounted name index"))
	}
	return it.Error()
}

// Original parts made before the name index are still mountable. Their
// discovery is a streaming envelope scan, while exact reads still point seek.
func visitLegacyMountNames(ctx context.Context, snapshot *pebble.Snapshot, d v2part.Descriptor, visit func([]byte, bool)) error {
	it, err := snapshot.NewIter(nil)
	if err != nil {
		return err
	}
	cursor := newHeaderCursor(it, nil)
	defer cursor.Close()
	var keys v2part.KeyDecoder
	for _, shard := range d.VShards {
		scope, err := partScopeKey(v2part.Key{Group: d.Scope.Group, Part: d.Scope.Part, Partition: d.Scope.Partition, VShard: shard})
		if err != nil {
			return err
		}
		for valid := cursor.SeekGE(scope); valid && bytes.HasPrefix(cursor.Key(), scope); valid = cursor.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			k, err := keys.Decode(cursor.Key())
			if err != nil {
				return err
			}
			if k.Archive != v2part.MetadataArchive {
				continue
			}
			lifecycle, err := rollupNameLifecycle(cursor.Value())
			if err != nil {
				return err
			}
			visit([]byte(k.Metric), lifecycle)
		}
	}
	return cursor.Error()
}
