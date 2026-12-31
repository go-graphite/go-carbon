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
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type mappedBytes []byte

func (b mappedBytes) Len() int                    { return len(b) }
func (b mappedBytes) Range(start, end int) []byte { return b[start:end] }

type blockIndex interface {
	Postings(context.Context, string, ...string) (index.Postings, error)
	PostingsForLabelMatching(context.Context, string, func(string) bool) index.Postings
	Series(context.Context, storage.SeriesRef, *labels.ScratchBuilder, *[]chunks.Meta) error
	Labels(context.Context, string) ([]string, error)
	Close() error
}

type fileIndex struct{ *index.Reader }

func (f fileIndex) Series(_ context.Context, ref storage.SeriesRef, builder *labels.ScratchBuilder, metas *[]chunks.Meta) error {
	return f.Reader.Series(ref, builder, metas)
}

func (f fileIndex) Labels(ctx context.Context, name string) ([]string, error) {
	if name == "" {
		return f.LabelNames(ctx)
	}
	return f.LabelValues(ctx, name, nil)
}

// Block owns the index and segment handles for one immutable TSDB block.
// Its metadata and index can be shared by concurrent queries until it closes.
type Block struct {
	lazy           *lazyBlock
	id             string
	min, max       int64
	index          blockIndex
	indexMap       mmap.MMap
	segments       []mmap.MMap
	remoteSegments []*remoteObject
	stones         tombstones.Reader
	diskPages      *diskPages
	lookups        *indexLookups
}

// missingBlockObject identifies a missing required bucket object, independent
// of errors from the local cache or from closing a partly opened block.
type missingBlockObject struct{ cause error }

func (e *missingBlockObject) Error() string { return e.cause.Error() }
func (e *missingBlockObject) Unwrap() error { return e.cause }

func requiredBlockObject(err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return &missingBlockObject{cause: err}
	}
	return err
}

func openBlock(ctx context.Context, bucket *FileBucket, files blockFiles) (_ *Block, err error) {
	b := &Block{id: files.id, min: files.min, max: files.max}
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("invalid TSDB index: %v", p)
		}
		if err != nil {
			if closeErr := b.Close(); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
		}
	}()
	b.indexMap, err = bucket.mapObject(ctx, path.Join(files.id, "index"))
	if err != nil {
		return nil, requiredBlockObject(err)
	}
	b.index, err = newFileBlockIndex(mappedBytes(b.indexMap))
	if err != nil {
		return nil, err
	}
	for _, name := range files.segments {
		segment, err := bucket.mapObject(ctx, path.Join(files.id, "chunks", name))
		if err != nil {
			return nil, requiredBlockObject(err)
		}
		b.segments = append(b.segments, segment)
		if !validSegmentHeader(segment) {
			return nil, fmt.Errorf("invalid TSDB chunk segment %q", name)
		}
	}
	b.stones, err = readTombstones(ctx, bucket, path.Join(files.id, tombstones.TombstonesFilename))
	if err != nil {
		return nil, err
	}
	return b, nil
}

func validSegmentHeader(data []byte) bool {
	return len(data) >= chunks.SegmentHeaderSize && binary.BigEndian.Uint32(data) == chunks.MagicChunks &&
		data[chunks.MagicChunksSize] == 1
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

// ID returns the source TSDB block identifier.
func (b *Block) ID() string { return b.id }

func (b *Block) Overlaps(start, end int64) bool {
	return b.min <= end && start < b.max
}

// WithOpen pins a live block's index and segments across a visit. The passed
// block is valid only until visit returns.
func (b *Block) WithOpen(ctx context.Context, visit func(*Block) error) error {
	return b.withOpen(ctx, nil, visit)
}

func (b *Block) withOpen(ctx context.Context, beforeWait func(), visit func(*Block) error) error {
	if b.lazy == nil {
		return visit(b)
	}
	open, err := b.lazy.source.acquire(ctx, b.lazy, beforeWait)
	if errors.Is(err, errMissingHistoryBlock) {
		return nil
	}
	if err != nil {
		return err
	}
	defer open.release()
	return visit(open.block)
}

// VisitOpenBlocks visits overlapping blocks in inventory order. While demand
// waits for a block, it can start opening later blocks in the same window.
func VisitOpenBlocks(ctx context.Context, blocks []*Block, start, end int64, visit func(*Block) error) error {
	for i, block := range blocks {
		if !block.Overlaps(start, end) {
			continue
		}
		err := block.withOpen(ctx, func() {
			source := block.lazy.source
			for _, next := range blocks[i+1:] {
				if next.lazy == nil || next.lazy.source != source || !next.Overlaps(start, end) || next.lazy.resident.Load() != nil {
					continue
				}
				if !source.tryPrefetch(ctx, next.lazy) {
					break
				}
			}
		}, visit)
		if err != nil {
			return err
		}
	}
	return nil
}

// Chunk returns the raw, checksum-verified TSDB chunk at ref.
func (b *Block) Chunk(ref chunks.ChunkRef) (chunkenc.Chunk, error) {
	return b.ChunkContext(context.Background(), ref)
}

// ChunkContext retrieves the same chunk with cancellation for remote reads.
func (b *Block) ChunkContext(ctx context.Context, ref chunks.ChunkRef) (chunkenc.Chunk, error) {
	return b.ChunkWithReservation(ctx, ref, nil)
}

// ChunkWithReservation calls reserve before allocating or pinning a remote
// chunk's backing range. The caller owns the charge while it borrows the chunk.
func (b *Block) ChunkWithReservation(ctx context.Context, ref chunks.ChunkRef, reserve func(int64) error) (chunkenc.Chunk, error) {
	if b.lazy != nil {
		open, err := b.lazy.source.acquire(ctx, b.lazy, nil)
		if err != nil {
			return nil, err
		}
		defer open.release()
		b = open.block
	}
	// Decode as unsigned offsets so invalid refs also fail safely on 32-bit.
	raw := uint64(ref)
	segment, offset := raw>>32, raw&0xffffffff
	if b.remoteSegments != nil {
		return b.remoteChunk(ctx, segment, int64(offset), ref, reserve)
	}
	if segment >= uint64(len(b.segments)) || offset < chunks.SegmentHeaderSize ||
		offset >= uint64(len(b.segments[segment])) {
		return nil, fmt.Errorf("TSDB chunk reference %d is out of bounds", ref)
	}
	return decodeChunk(b.segments[segment][offset:], ref)
}

const chunkOverhead = chunks.ChunkEncodingSize + crc32.Size

func decodeChunk(data []byte, ref chunks.ChunkRef) (chunkenc.Chunk, error) {
	length, n := binary.Uvarint(data)
	if n <= 0 || len(data)-n < chunkOverhead || length > uint64(len(data)-n-chunkOverhead) {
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
		b.indexMap = nil
	}
	for i := range b.segments {
		err = errors.Join(err, b.segments[i].Unmap())
	}
	b.segments = nil
	if b.diskPages != nil {
		err = errors.Join(err, b.diskPages.release())
		b.diskPages = nil
	}
	return err
}
