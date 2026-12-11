package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/prometheus/prometheus/model/labels"
)

const (
	s3FrameTableName     = "frames.bin"
	s3FrameTableMagic    = "GCPFRM01"
	maxS3FrameTableBytes = 64 << 20
)

var errS3FrameTable = errors.New("invalid sealed frame table")

// After the version, each data frame has its stored length and SHA-256.
// Offsets are implicit because frames are contiguous. Two edge row keys
// (when nonempty) and the sparse directory follow the data records. The
// directory uses the index object digest as its binding and hashes full
// stored index frames, including their envelope.
func readS3FrameTable(raw []byte, d partDescriptor, remote *s3PartData, out *sealedPart) (builtSparseDirectory, error) {
	var built builtSparseDirectory
	if !bytes.HasPrefix(raw, []byte(s3FrameTableMagic)) {
		return built, errS3FrameTable
	}
	raw = raw[len(s3FrameTableMagic):]
	count := (d.DataRawBytes-1)/dataBlockSize + 1
	if count > uint64(len(raw)/sparseFrameBytes) {
		return built, errS3FrameTable
	}
	out.frames = make([]int64, int(count))
	remote.digests = make([]v2part.Digest, int(count))
	offset := int64(len(compressedMagic))
	for i := range out.frames {
		size := int64(binary.LittleEndian.Uint32(raw))
		if size <= 8 || size > 8+maxStoredBlockSize || size > remote.size-offset {
			return built, errS3FrameTable
		}
		out.frames[i], remote.digests[i] = offset, v2part.Digest(raw[4:sparseFrameBytes])
		offset += size
		raw = raw[sparseFrameBytes:]
	}
	if offset != remote.size {
		return built, errS3FrameTable
	}
	if d.SourceRows != 0 {
		r := bytes.NewReader(raw)
		var err error
		built.first, err = readSourceRowKey(r)
		if err != nil {
			return built, err
		}
		built.last, err = readSourceRowKey(r)
		if err != nil || labels.Compare(built.first, built.last) > 0 ||
			(d.SourceRows == 1) != labels.Equal(built.first, built.last) {
			return built, errS3FrameTable
		}
		raw = raw[len(raw)-r.Len():]
	}
	built.data = raw
	return built, nil
}

func appendS3Frame(raw []byte, frame []byte) []byte {
	digest := sha256.Sum256(frame)
	raw = binary.LittleEndian.AppendUint32(raw, uint32(len(frame)))
	return append(raw, digest[:]...)
}

func appendS3Boundary(raw []byte, key labels.Labels) []byte {
	raw = binary.AppendUvarint(raw, uint64(key.Len()))
	key.Range(func(l labels.Label) {
		raw = appendText(raw, l.Name)
		raw = appendText(raw, l.Value)
	})
	return raw
}

func (s *s3ReadSource) openFrameTable(ctx context.Context, shard string, publication v2part.Digest, d partDescriptor) (sealedPart, error) {
	ref := d.FrameTable
	key := s3ObjectKey(shard, "frames", ref.SHA256)
	raw, err := s.readPinnedSize(ctx, publication, key, ref.SHA256, int64(ref.Bytes), int64(ref.Bytes))
	if err != nil {
		return sealedPart{}, err
	}
	out := sealedPart{desc: d}
	out.s3Data = s.partData(shard, publication, d.Files[0])
	built, err := readS3FrameTable(raw, d, out.s3Data, &out)
	if err != nil {
		return sealedPart{}, fmt.Errorf("%w: parse %q: %w", ErrS3Corrupt, key, err)
	}
	index := d.Files[1]
	dir, err := readSparseDirectory(built.data, index.SHA256, d)
	if err != nil {
		return sealedPart{}, fmt.Errorf("%w: parse %q: %w", ErrS3Corrupt, key, err)
	}
	indexKey := s3ObjectKey(shard, "index", index.SHA256)
	object := &s3FrameObject{
		source: s, key: indexKey, size: int64(index.Bytes), publication: publication,
		frame: func(id uint64) s3FrameRange {
			f := dir.frames[id]
			return s3FrameRange{offset: f.offset - 8, end: f.offset + int64(f.size), digest: f.digest}
		},
	}
	if s.cache != nil {
		object.cacheKey = s3CacheDigest(s, publication, indexKey, index.SHA256, 0, 0)
	}
	out.sparse = &sparsePart{
		desc: d, directory: dir, first: built.first, last: built.last,
		openGate: make(chan struct{}, 1), cache: s.indexCache, remote: object,
		openRemoteFull: func(ctx context.Context) (sealedPart, error) {
			return s.openIndex(ctx, shard, publication, d)
		},
	}
	return out, nil
}
