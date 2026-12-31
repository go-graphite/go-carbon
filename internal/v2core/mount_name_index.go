package v2core

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"os"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/go-graphite/go-carbon/internal/partsformat"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// The first mount records whether the LSM holds any unbound archive rows.
// Subsequent local seals publish their rows outside the LSM. A legacy copy
// can add rows to the LSM, but always carries its own non-mount binding.
var mountOnlyLSMKey = []byte{255, 'V', '2', 'L', 0}
var mountNameIndexPrefix = []byte{255, 'V', '2', 'N', 0}
var mountIndexCRC = crc32.MakeTable(crc32.Castagnoli)

const mountIndexChunkSize = 256 << 10

// Copy the sealed index verbatim into the same ingest as the hidden binding.
// The data SST may be rewritten by Pebble after publication. The index lives
// in the snapshot keyspace, so it remains valid across that compaction.
func copyMountNameIndex(ctx context.Context, w *sstable.Writer, path string, d v2part.Descriptor) (err error) {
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
	var scratch []byte
	var offset, count uint64
	for valid := it.First(); valid; valid = it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		key, data := it.Key(), it.Value()
		if len(key) != len(prefix)+8 || binary.BigEndian.Uint64(key[len(prefix):]) != offset ||
			uint64(len(data)) != min(mountIndexChunkSize, index.Bytes-offset) {
			return errors.New("invalid mounted name index chunk")
		}
		offset += uint64(len(data))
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
