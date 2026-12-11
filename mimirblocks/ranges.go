package mimirblocks

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"path"
	"strconv"

	"github.com/blevesearch/mmap-go"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type mappedBytes []byte

func (b mappedBytes) Len() int                    { return len(b) }
func (b mappedBytes) Range(start, end int) []byte { return b[start:end] }

// Block owns the mappings for one immutable TSDB block. Its metadata and
// index can be shared by concurrent queries until it is closed.
type Block struct {
	min, max int64
	index    *index.Reader
	indexMap mmap.MMap
	segments []mmap.MMap
	stones   tombstones.Reader
}

func openBlock(ctx context.Context, bucket *FileBucket, files blockFiles) (_ *Block, err error) {
	b := &Block{min: files.min, max: files.max}
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("invalid TSDB index: %v", p)
		}
		if err != nil {
			err = errors.Join(err, b.Close())
		}
	}()
	b.indexMap, err = bucket.mapObject(ctx, path.Join(files.id, "index"))
	if err != nil {
		return nil, err
	}
	b.index, err = index.NewReader(mappedBytes(b.indexMap), index.DecodePostingsRaw)
	if err != nil {
		return nil, err
	}
	for _, name := range files.segments {
		segment, err := bucket.mapObject(ctx, path.Join(files.id, "chunks", name))
		if err != nil {
			return nil, err
		}
		b.segments = append(b.segments, segment)
		if len(segment) < chunks.SegmentHeaderSize || binary.BigEndian.Uint32(segment) != chunks.MagicChunks ||
			segment[chunks.MagicChunksSize] != 1 {
			return nil, fmt.Errorf("invalid TSDB chunk segment %q", name)
		}
	}
	b.stones, err = readTombstones(ctx, bucket, path.Join(files.id, tombstones.TombstonesFilename))
	if err != nil {
		return nil, err
	}
	return b, nil
}

func isChunkSegment(name string) bool {
	_, err := strconv.ParseUint(name, 10, 64)
	return err == nil
}

func readTombstones(ctx context.Context, bucket Bucket, key string) (tombstones.Reader, error) {
	data, err := bucket.Get(ctx, key, 0, -1)
	if errors.Is(err, fs.ErrNotExist) {
		return tombstones.NewMemTombstones(), nil
	}
	if err != nil {
		return nil, err
	}
	// A TSDB tombstone file has a magic number, versioned data, and a
	// Castagnoli checksum of the records following the version byte.
	if len(data) < 9 || binary.BigEndian.Uint32(data) != tombstones.MagicTombstone {
		return nil, errors.New("invalid TSDB tombstone header")
	}
	end := len(data) - crc32.Size
	if crc32.Checksum(data[5:end], crcTable) != binary.BigEndian.Uint32(data[end:]) {
		return nil, errors.New("TSDB tombstone checksum mismatch")
	}
	return tombstones.Decode(data[4:end])
}

func (b *Block) Overlaps(start, end int64) bool {
	return b.min <= end && start < b.max
}

// Chunk returns the raw, checksum-verified TSDB chunk at ref. Its payload is
// borrowed from the mapping and is valid until the block closes.
func (b *Block) Chunk(ref chunks.ChunkRef) (chunkenc.Chunk, error) {
	// Decode as unsigned offsets so invalid refs also fail safely on 32-bit.
	raw := uint64(ref)
	segment, offset := raw>>32, raw&0xffffffff
	if segment >= uint64(len(b.segments)) || offset < chunks.SegmentHeaderSize ||
		offset >= uint64(len(b.segments[segment])) {
		return nil, fmt.Errorf("TSDB chunk reference %d is out of bounds", ref)
	}
	data := b.segments[segment][offset:]
	length, n := binary.Uvarint(data)
	const overhead = chunks.ChunkEncodingSize + crc32.Size
	if n <= 0 || len(data)-n < overhead || length > uint64(len(data)-n-overhead) {
		return nil, fmt.Errorf("TSDB chunk reference %d has invalid length", ref)
	}
	payload := data[n : n+chunks.ChunkEncodingSize+int(length)]
	if crc32.Checksum(payload, crcTable) != binary.BigEndian.Uint32(data[n+len(payload):]) {
		return nil, fmt.Errorf("TSDB chunk reference %d checksum mismatch", ref)
	}
	return chunkenc.FromData(chunkenc.Encoding(payload[0]), payload[1:])
}

func (b *Block) Close() error {
	var err error
	if b.index != nil {
		err = b.index.Close()
		b.index = nil
	}
	if b.stones != nil {
		err = errors.Join(err, b.stones.Close())
		b.stones = nil
	}
	if b.indexMap != nil {
		err = errors.Join(err, b.indexMap.Unmap())
	}
	for i := range b.segments {
		err = errors.Join(err, b.segments[i].Unmap())
	}
	b.segments = nil
	return err
}
