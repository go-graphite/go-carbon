package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"slices"
	"sync"

	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	floatIndexCheckpointMagic    = "GCPFIDX1"
	floatIndexCompressedMagic    = "GCPFIDXZ"
	maxFloatIndexCheckpointBytes = 1 << 30
	maxPooledFloatIndexBuffer    = 32 << 20
)

var errFloatIndexCheckpoint = errors.New("invalid float index checkpoint")

type floatIndexCheckpointScratch struct {
	encoder floatIndexEncoder
	raw     []byte
	packed  []byte
}

var floatIndexCheckpointPool = sync.Pool{
	New: func() any { return &floatIndexCheckpointScratch{} },
}

// WriteFloatSealIndexes persists the already verified seal's query indexes.
// These files derive from the canonical parts and never replace them.
func WriteFloatSealIndexes(ctx context.Context, dir string, seal FloatSeal, compressed bool) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	var scratch *floatIndexCheckpointScratch
	if compressed {
		scratch = floatIndexCheckpointPool.Get().(*floatIndexCheckpointScratch)
		defer func() {
			// A particularly large part must not leave its buffers in the pool.
			if cap(scratch.raw) > maxPooledFloatIndexBuffer {
				scratch.raw = nil
			}
			if cap(scratch.packed) > maxPooledFloatIndexBuffer {
				scratch.packed = nil
			}
			floatIndexCheckpointPool.Put(scratch)
		}()
	}
	for _, block := range seal.blocks {
		for _, part := range block.parts {
			if err := ctx.Err(); err != nil {
				return err
			}
			raw, err := part.desc.seal()
			if err != nil {
				return err
			}
			digest := sha256.Sum256(raw)
			if err := writeFloatIndexCheckpoint(ctx, root, digest, &part, scratch); err != nil {
				return err
			}
		}
	}
	return syncDirectory(root)
}

func floatIndexCheckpointName(digest v2part.Digest) string {
	return indexImageName(digest)
}

func writeFloatIndexCheckpoint(ctx context.Context, root *os.Root, digest v2part.Digest, p *sealedPart, scratch *floatIndexCheckpointScratch) (err error) {
	index := p.index
	if index == nil {
		b, err := newSealQueryIndexBuilder(ctx, p.keys)
		if err != nil {
			return err
		}
		for _, key := range p.keys {
			if err := b.add(key); err != nil {
				return err
			}
		}
		index = compactFloatIndex(b.finishSeal())
	}

	q, compact := floatIndexParts(index)
	if q == nil {
		return errFloatIndexCheckpoint
	}
	var out []byte
	if scratch != nil {
		out = scratch.raw[:0]
	}
	out = slices.Grow(out, floatIndexCheckpointSize(p.runs, q, compact))
	out = append(out, floatIndexCheckpointMagic...)
	out = append(out, digest[:]...)
	for _, r := range p.runs {
		out = appendRunIndex(out, r)
	}
	if compact != nil {
		out = append(out, byte(compact.width))
		out = binary.AppendUvarint(out, uint64(compact.layoutCount()))
		for i := range compact.layoutCount() {
			out = appendFloatWords(out, compact.layoutAt(uint16(i)))
		}
		out, _ = binary.Append(out, binary.LittleEndian, compact.rowIDs)
		out = protowire.AppendBytes(out, compact.values)
	} else {
		out = append(out, 0)
		out = appendFloatWords(out, q.pairs)
	}
	out, _ = binary.Append(out, binary.LittleEndian, q.offsets)
	out = binary.AppendUvarint(out, uint64(q.symbolCount()))
	for i := range q.symbolCount() {
		out = protowire.AppendString(out, q.symbolAt(uint32(i)))
	}
	out = binary.AppendUvarint(out, uint64(q.metricCount()))
	for metric, ranges := range q.metricPostingsSeq() {
		out = protowire.AppendString(out, metric)
		out = binary.AppendUvarint(out, uint64(len(ranges)))
		for _, r := range ranges {
			out = binary.LittleEndian.AppendUint32(out, r.start)
			out = binary.LittleEndian.AppendUint32(out, r.end)
		}
	}
	sum := sha256.Sum256(out)
	out = append(out, sum[:]...)
	if scratch != nil {
		scratch.raw = out
		dst := scratch.packed[:0]
		dst = append(dst, floatIndexCompressedMagic...)
		packed, err := scratch.encoder.encode(dst, out)
		if err != nil {
			return err
		}
		scratch.packed = packed
		if len(scratch.packed) < len(out) {
			out = scratch.packed
		}
	}
	name := floatIndexCheckpointName(digest)
	temp := name + ".tmp"
	if err := root.Remove(temp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := root.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer root.Remove(temp)
	_, err = f.Write(out)
	if err == nil {
		err = filesync.File(f)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return root.Rename(temp, name)
}

// Reserve the serialization buffer once, including the variable-length
// sections that can exceed the run table on high-cardinality parts.
func floatIndexCheckpointSize(runs []run, q *queryIndex, compact *floatQueryIndex) int {
	size := uint64(len(floatIndexCheckpointMagic) + 2*sha256.Size + 1)
	for _, r := range runs {
		size += uint64(protowire.SizeVarint(r.Offset) + protowire.SizeVarint(r.Bytes) +
			protowire.SizeVarint(protowire.EncodeZigZag(r.MinMS)) + protowire.SizeVarint(protowire.EncodeZigZag(r.MaxMS)))
	}
	if compact == nil {
		size += uint64(protowire.SizeVarint(uint64(len(q.pairs)))) + 4*uint64(len(q.pairs))
	} else {
		size += uint64(protowire.SizeVarint(uint64(compact.layoutCount())))
		for i := range compact.layoutCount() {
			layout := compact.layoutAt(uint16(i))
			size += uint64(protowire.SizeVarint(uint64(len(layout)))) + 4*uint64(len(layout))
		}
		size += 2*uint64(len(compact.rowIDs)) + uint64(protowire.SizeBytes(len(compact.values)))
	}
	size += 4*uint64(len(q.offsets)) + uint64(protowire.SizeVarint(uint64(q.symbolCount())))
	for i := range q.symbolCount() {
		size += uint64(protowire.SizeBytes(len(q.symbolAt(uint32(i)))))
	}
	size += uint64(protowire.SizeVarint(uint64(q.metricCount())))
	for metric, ranges := range q.metricPostingsSeq() {
		size += uint64(protowire.SizeBytes(len(metric))+protowire.SizeVarint(uint64(len(ranges)))) + 8*uint64(len(ranges))
	}
	// The on-disk reader caps checkpoint sizes. Leave exceptionally large
	// inputs to the existing append path instead of reserving a huge buffer.
	if size > maxFloatIndexCheckpointBytes {
		return 0
	}
	return int(size)
}

func appendFloatWords(out []byte, words []uint32) []byte {
	out = binary.AppendUvarint(out, uint64(len(words)))
	out, _ = binary.Append(out, binary.LittleEndian, words)
	return out
}

type floatIndexInput struct {
	raw []byte
	err error
}

func (in *floatIndexInput) take(n int) []byte {
	if n < 0 || n > len(in.raw) {
		in.err = errFloatIndexCheckpoint
		return nil
	}
	head := in.raw[:n]
	in.raw = in.raw[n:]
	return head
}

func (in *floatIndexInput) count(minBytes int) int {
	value, n := binary.Uvarint(in.raw)
	if n <= 0 || value > uint64((len(in.raw)-max(n, 0))/minBytes) {
		in.err = errFloatIndexCheckpoint
		return 0
	}
	in.raw = in.raw[n:]
	return int(value)
}

func (in *floatIndexInput) text() []byte {
	return in.take(in.count(1))
}

func (in *floatIndexInput) words(n int) []uint32 {
	if n > len(in.raw)/4 {
		in.err = errFloatIndexCheckpoint
		return nil
	}
	words := make([]uint32, n)
	_, _ = binary.Decode(in.take(n*4), binary.LittleEndian, words)
	return words
}

func readFloatIndexCheckpoint(path string, d partDescriptor, digest v2part.Digest) ([]run, partQueryIndex, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	// The canonical index contains all the same rows plus repeated labels.
	// Allow room for fixed-width IDs and the postings directory.
	raw, err := io.ReadAll(io.LimitReader(f, maxFloatIndexCheckpointBytes+1))
	if err != nil {
		return nil, nil, err
	}
	if bytes.HasPrefix(raw, []byte(floatIndexCompressedMagic)) {
		decoder, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(maxFloatIndexCheckpointBytes))
		if err != nil {
			return nil, nil, err
		}
		raw, err = decoder.DecodeAll(raw[len(floatIndexCompressedMagic):], nil)
		decoder.Close()
		if err != nil {
			return nil, nil, err
		}
	}
	const header = len(floatIndexCheckpointMagic) + sha256.Size
	if len(raw) < header+sha256.Size || len(raw) > maxFloatIndexCheckpointBytes {
		return nil, nil, errFloatIndexCheckpoint
	}
	body, checksum := raw[:len(raw)-sha256.Size], raw[len(raw)-sha256.Size:]
	sum := sha256.Sum256(body)
	if !bytes.Equal(checksum, sum[:]) || string(body[:len(floatIndexCheckpointMagic)]) != floatIndexCheckpointMagic ||
		v2part.Digest(body[len(floatIndexCheckpointMagic):header]) != digest {
		return nil, nil, errFloatIndexCheckpoint
	}
	payload := body[header:]
	if d.SourceRows > uint64(len(payload)/4) || d.SourceRows >= math.MaxInt {
		return nil, nil, errFloatIndexCheckpoint
	}
	rows := int(d.SourceRows)
	reader := bytes.NewReader(payload)
	offset := uint64(len(d.dataMagic()))
	runs := make([]run, rows)
	for i := range runs {
		runs[i], err = readRunIndex(reader, &offset, d.DataRawBytes)
		if err != nil {
			return nil, nil, err
		}
	}
	width, err := reader.ReadByte()
	if err != nil || offset != d.DataRawBytes {
		return nil, nil, errFloatIndexCheckpoint
	}
	in := &floatIndexInput{raw: payload[len(payload)-reader.Len():]}
	q := &queryIndex{}
	var compact *floatQueryIndex
	switch width {
	case 0:
		q.pairs = in.words(in.count(4))
	case 2, 3:
		layoutCount := in.count(1)
		if layoutCount > math.MaxUint16+1 || rows > len(in.raw)/2 {
			return nil, nil, errFloatIndexCheckpoint
		}
		compact = &floatQueryIndex{width: int(width), layouts: make([][]uint32, layoutCount)}
		for i := range compact.layouts {
			compact.layouts[i] = in.words(in.count(4))
		}
		if rawIDs := in.take(rows * 2); rawIDs != nil {
			compact.rowIDs = make([]uint16, rows)
			_, _ = binary.Decode(rawIDs, binary.LittleEndian, compact.rowIDs)
		}
		compact.values = slices.Clone(in.text())
	default:
		return nil, nil, errFloatIndexCheckpoint
	}
	q.offsets = in.words(rows + 1)
	q.symbols = make([]string, in.count(1))
	for i := range q.symbols {
		q.symbols[i] = string(in.text())
	}
	metrics := in.count(2)
	q.metrics = make(map[string][]rowRange, metrics)
	for range metrics {
		name := string(in.text())
		count := in.count(8)
		if count == 0 || count > rows || q.metrics[name] != nil {
			return nil, nil, errFloatIndexCheckpoint
		}
		ranges := make([]rowRange, count)
		var end uint32
		for i := range ranges {
			b := in.take(8)
			if b == nil {
				return nil, nil, errFloatIndexCheckpoint
			}
			start, stop := binary.LittleEndian.Uint32(b), binary.LittleEndian.Uint32(b[4:])
			if start < end || start >= stop || uint64(stop) > uint64(rows) {
				return nil, nil, errFloatIndexCheckpoint
			}
			ranges[i], end = rowRange{start, stop}, stop
		}
		q.metrics[name] = ranges
	}
	if in.err != nil || len(in.raw) != 0 || q.symbolCount() == 0 || q.offsets[0] != 0 {
		return nil, nil, errFloatIndexCheckpoint
	}
	if compact != nil {
		compact.queryIndex = *q
		if !compact.validCheckpointRows() {
			return nil, nil, errFloatIndexCheckpoint
		}
		return runs, compact, nil
	}
	for i := range rows {
		if q.offsets[i+1] <= q.offsets[i] || q.offsets[i+1]%2 != 0 {
			return nil, nil, errFloatIndexCheckpoint
		}
	}
	if uint64(q.offsets[rows]) != uint64(len(q.pairs)) || !floatSymbolsContain(q.symbols, q.pairs) {
		return nil, nil, errFloatIndexCheckpoint
	}
	return runs, q, nil
}

func floatSymbolsContain(symbols []string, ids []uint32) bool {
	for _, id := range ids {
		if uint64(id) >= uint64(len(symbols)) {
			return false
		}
	}
	return true
}

func (q *floatQueryIndex) validCheckpointRows() bool {
	if len(q.rowIDs)+1 != len(q.offsets) ||
		uint64(q.offsets[len(q.rowIDs)])*uint64(q.width) != uint64(len(q.values))*2 ||
		len(q.values)%q.width != 0 {
		return false
	}
	for _, layout := range q.layouts {
		if len(layout) == 0 || !floatSymbolsContain(q.symbols, layout) {
			return false
		}
	}
	for row, id := range q.rowIDs {
		start, end := q.offsets[row], q.offsets[row+1]
		if int(id) >= len(q.layouts) || end < start || uint64(end-start) != 2*uint64(len(q.layouts[id])) {
			return false
		}
	}
	for pos := 0; pos < len(q.values); pos += q.width {
		id := uint32(binary.LittleEndian.Uint16(q.values[pos:]))
		if q.width == 3 {
			id |= uint32(q.values[pos+2]) << 16
		}
		if uint64(id) >= uint64(q.symbolCount()) {
			return false
		}
	}
	return true
}
