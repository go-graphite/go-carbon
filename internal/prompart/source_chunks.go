package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

const (
	sourceDataMagic        = "GCPS\x01"
	compactSourceDataMagic = "GCPS\x02"
)

type sourceChunk struct {
	chunks.Meta
	digest []byte // Borrowed from a legacy run.
}

type sourceRun struct {
	ref     storage.SeriesRef
	chunks  []sourceChunk
	deleted tombstones.Intervals
}

// prepareSourceRun borrows the TSDB reader's chunk bytes until the source
// closes. ChunkOrIterable checks the TSDB segment CRC before returning them.
func (s sourceBlock) prepareSourceRun(ctx context.Context, series sourceSeries, dst *sourceRun) error {
	clear(dst.chunks)
	dst.chunks = dst.chunks[:0]
	dst.ref = series.ref
	var err error
	dst.deleted, err = s.deletions.Get(series.ref)
	if err != nil {
		return err
	}
	if err := validateDeletions(dst.deleted); err != nil {
		return err
	}
	for _, meta := range series.chunks {
		if err := ctx.Err(); err != nil {
			return err
		}
		chunk, iterable, err := s.chunks.ChunkOrIterable(meta)
		if err != nil {
			return fmt.Errorf("read source chunk %d: %w", meta.Ref, err)
		}
		if iterable != nil || chunk == nil {
			return fmt.Errorf("unsupported TSDB iterable chunk %d", meta.Ref)
		}
		meta.Chunk = chunk
		dst.chunks = append(dst.chunks, sourceChunk{Meta: meta})
	}
	return nil
}

func validateDeletions(intervals tombstones.Intervals) error {
	for i, iv := range intervals {
		if iv.Mint > iv.Maxt || i > 0 && iv.Mint <= intervals[i-1].Maxt {
			return errors.New("invalid source tombstone intervals")
		}
	}
	return nil
}

func sourceChunkDigest(enc chunkenc.Encoding, payload []byte) (digest v2part.Digest) {
	h := sha256.New()
	h.Write([]byte{byte(enc)})
	h.Write(payload)
	h.Sum(digest[:0])
	return digest
}

const (
	packedSourceChunk   = 0x80
	maxSourceCountBytes = 3 // A uint16 sample count takes at most three varint bytes.
)

type sourceChunkWriter struct {
	it     chunkenc.Iterator
	points []sample
	packed []byte
}

// appendRun seals the prepared refs. A regular XOR chunk can use the native
// scalar codec if its exact original payload can be reconstructed. All other
// chunks keep their original bytes, including start times and histogram fields.
func (w *sourceChunkWriter) appendRun(b []byte, r sourceRun, desc *partDescriptor) []byte {
	compact := desc.Version == compactSourceVersion
	b = binary.AppendUvarint(b, uint64(r.ref))
	b = binary.AppendUvarint(b, uint64(len(r.deleted)))
	for _, iv := range r.deleted {
		b = binary.AppendVarint(b, iv.Mint)
		b = binary.AppendVarint(b, iv.Maxt)
	}
	b = binary.AppendUvarint(b, uint64(len(r.chunks)))
	for _, c := range r.chunks {
		b = binary.AppendUvarint(b, uint64(c.Ref))
		if compact {
			b = binary.AppendUvarint(b, uint64(c.MinTime)-uint64(desc.SourceBounds.MinTime))
			b = binary.AppendUvarint(b, uint64(c.MaxTime)-uint64(c.MinTime))
		} else {
			b = binary.AppendVarint(b, c.MinTime)
			b = binary.AppendVarint(b, c.MaxTime)
		}
		enc := byte(c.Chunk.Encoding())
		payload := c.Chunk.Bytes()
		if enc == byte(chunkenc.EncXOR) && w.packXOR(c) {
			b = append(b, enc|packedSourceChunk)
			b = binary.AppendUvarint(b, uint64(len(w.points)))
			payload = w.packed
		} else {
			b = append(b, enc)
		}
		b = binary.AppendUvarint(b, uint64(len(payload)))
		if !compact {
			digest := sourceChunkDigest(c.Chunk.Encoding(), c.Chunk.Bytes())
			b = append(b, digest[:]...)
		}
		b = append(b, payload...)
	}
	return b
}

// packXOR runs after validation of the source iterator. Exact re-encoding
// covers source encoders with different padding, chunk cuts or representations.
func (w *sourceChunkWriter) packXOR(c sourceChunk) bool {
	w.it = c.Chunk.Iterator(w.it)
	w.points = w.points[:0]
	for w.it.Next() != chunkenc.ValNone {
		t, v := w.it.At()
		w.points = append(w.points, sample{Timestamp: t, Value: v})
	}
	if w.it.Err() != nil {
		return false
	}
	var err error
	w.packed, err = appendSeriesRun(w.packed[:0], w.points)
	if err != nil || len(w.packed)+maxSourceCountBytes >= len(c.Chunk.Bytes()) {
		return false
	}
	original, err := sourceXOR(w.points)
	return err == nil && bytes.Equal(original.Bytes(), c.Chunk.Bytes())
}

func sourceXOR(points []sample) (chunkenc.Chunk, error) {
	c := chunkenc.NewXORChunk()
	app, err := c.Appender()
	if err != nil {
		return nil, err
	}
	for i, p := range points {
		if p.Histogram != nil || i > 0 && p.Timestamp <= points[i-1].Timestamp {
			return nil, errors.New("invalid packed XOR source samples")
		}
		app.Append(0, p.Timestamp, p.Value)
	}
	return c, nil
}

// sourceCursor reads lengths without allocating from an unchecked count.
// Each payload is contained in the already bounded sample run.
type sourceCursor struct {
	b   []byte
	err error
}

func (c *sourceCursor) u() uint64 {
	if len(c.b) != 0 && c.b[0] < 0x80 {
		x := c.b[0]
		c.b = c.b[1:]
		return uint64(x)
	}
	x, n := binary.Uvarint(c.b)
	c.advance(n)
	return x
}

func (c *sourceCursor) i() int64 {
	x, n := binary.Varint(c.b)
	c.advance(n)
	return x
}

func (c *sourceCursor) advance(n int) {
	if n <= 0 {
		c.err = errors.New("invalid source run varint")
		return
	}
	c.b = c.b[n:]
}

func (c *sourceCursor) take(n uint64) []byte {
	if n > uint64(len(c.b)) {
		c.err = io.ErrUnexpectedEOF
		return nil
	}
	b := c.b[:int(n)]
	c.b = c.b[int(n):]
	return b
}

type sourceChunkReader struct {
	points []sample
	floats []points.Point
}

// readRunPlan validates every chunk header in source order. When a plan is
// supplied it keeps references to overlapping payloads for later loading.
func (r *sourceChunkReader) readRunPlan(data []byte, desc *partDescriptor, dst *sourceRun, loadChunks bool, plan *sourceChunkPlan) error {
	bounds := desc.blockBounds()
	compact := desc.Version == compactSourceVersion
	digestSize := sha256.Size
	if compact {
		digestSize = 0
	}
	if plan != nil {
		clear(plan.chunks)
		plan.chunks = plan.chunks[:0]
	}
	clear(dst.chunks)
	dst.chunks = dst.chunks[:0]
	dst.deleted = dst.deleted[:0]
	c := sourceCursor{b: data}
	dst.ref = storage.SeriesRef(c.u())
	n := c.u()
	if n > uint64(len(c.b))/2 {
		return errors.New("invalid source tombstone count")
	}
	for range n {
		dst.deleted = append(dst.deleted, tombstones.Interval{Mint: c.i(), Maxt: c.i()})
	}
	if err := validateDeletions(dst.deleted); err != nil {
		return err
	}

	n = c.u()
	if n == 0 || n > uint64(len(c.b))/uint64(digestSize+7) {
		return errors.New("invalid source chunk count")
	}
	for range n {
		meta := chunks.Meta{Ref: chunks.ChunkRef(c.u())}
		if compact {
			start, width := c.u(), c.u()
			span := uint64(bounds.max) - uint64(bounds.min)
			// Check in unsigned space before reconstructing signed timestamps.
			if start >= span || width >= span-start {
				return fmt.Errorf("source chunk %d bounds outside block", meta.Ref)
			}
			meta.MinTime = int64(uint64(bounds.min) + start)
			meta.MaxTime = int64(uint64(meta.MinTime) + width)
		} else {
			meta.MinTime, meta.MaxTime = c.i(), c.i()
		}
		rawEncoding := c.take(1)
		if c.err != nil {
			return c.err
		}
		encoding := chunkenc.Encoding(rawEncoding[0] &^ packedSourceChunk)
		packed := rawEncoding[0]&packedSourceChunk != 0
		var count uint64
		if packed {
			count = c.u()
			if encoding != chunkenc.EncXOR || count == 0 || count > math.MaxUint16 {
				return errors.New("invalid packed source chunk header")
			}
		}
		size := c.u()
		var sum []byte
		if digestSize != 0 {
			sum = c.take(uint64(digestSize))
		}
		payload := c.take(size)
		if c.err != nil {
			return c.err
		}
		if !bounds.contains(meta) {
			return fmt.Errorf("source chunk %d bounds outside block", meta.Ref)
		}
		if len(dst.chunks) != 0 && meta.MinTime <= dst.chunks[len(dst.chunks)-1].MaxTime {
			return fmt.Errorf("overlapping or unordered source chunk %d", meta.Ref)
		}
		if plan != nil {
			if plan.includes(meta, dst.deleted) {
				plan.chunks = append(plan.chunks, plannedSourceChunk{len(dst.chunks), encoding, int(count), payload})
			}
		} else if loadChunks {
			chunk, err := r.readPayload(encoding, int(count), payload, sum)
			if err != nil {
				return fmt.Errorf("source chunk %d: %w", meta.Ref, err)
			}
			meta.Chunk = chunk
		}
		dst.chunks = append(dst.chunks, sourceChunk{Meta: meta, digest: sum})
	}
	if c.err != nil {
		return c.err
	}
	if len(c.b) != 0 {
		return errors.New("trailing bytes in source run")
	}
	return nil
}

func (r *sourceChunkReader) readPayload(encoding chunkenc.Encoding, packedCount int, payload []byte, digest []byte) (chunkenc.Chunk, error) {
	if packedCount == 0 {
		if !matchesSourceDigest(encoding, payload, digest) {
			return nil, errors.New("digest mismatch")
		}
		return chunkenc.FromData(encoding, payload)
	}
	points, err := r.readPacked(payload, packedCount)
	if err != nil {
		return nil, err
	}
	return recoverSourceXOR(encoding, points, digest)
}

func recoverSourceXOR(encoding chunkenc.Encoding, points []sample, digest []byte) (chunkenc.Chunk, error) {
	chunk, err := sourceXOR(points)
	if err != nil {
		return nil, err
	}
	if !matchesSourceDigest(encoding, chunk.Bytes(), digest) {
		return nil, errors.New("digest mismatch")
	}
	return chunk, nil
}

func (r *sourceChunkReader) readPacked(payload []byte, count int) ([]sample, error) {
	points, err := decodeNativeRun(payload, count, r.points[:0])
	if err != nil {
		return nil, err
	}
	r.points = points
	if len(points) != count {
		return nil, errors.New("packed source chunk count mismatch")
	}
	return points, nil
}

func matchesSourceDigest(encoding chunkenc.Encoding, payload, digest []byte) bool {
	if digest == nil {
		return true // Compact records are authenticated at frame granularity.
	}
	sum := sourceChunkDigest(encoding, payload)
	return bytes.Equal(sum[:], digest)
}

func equalSourceRun(a, b sourceRun) bool {
	return a.ref == b.ref && slices.Equal(a.deleted, b.deleted) &&
		slices.EqualFunc(a.chunks, b.chunks, func(x, y sourceChunk) bool {
			return x.Ref == y.Ref && x.MinTime == y.MinTime && x.MaxTime == y.MaxTime &&
				x.Chunk.Encoding() == y.Chunk.Encoding() && bytes.Equal(x.Chunk.Bytes(), y.Chunk.Bytes())
		})
}
