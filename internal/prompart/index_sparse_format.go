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
	"os"
	"unicode/utf8"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
)

const (
	sparseIndexMagic    = "GCPSIDR1"
	sparseFilterMagic   = "GCPSIDR3"
	sparsePrefixMagic   = "GCPSIDR4"
	sparseIndexName     = "index.sparse"
	maxSparseIndexBytes = 64 << 20
	sparseFrameBytes    = 4 + sha256.Size
)

var errSparseIndex = errors.New("invalid sealed sparse index")

type sparseFrame struct {
	offset int64 // Stored payload offset in the canonical index.
	size   uint32
	digest v2part.Digest
}

type sparseAnchor struct {
	index, data uint64 // Raw offsets in the canonical index and data.
}

type sparseSpan struct {
	sparseAnchor
	rows   uint32
	end    uint64 // End of this span in the raw index.
	filter spanFilter
	prefix spanFilter
}

type sparseDirectory struct {
	frames      []sparseFrame
	postings    map[string][]sparseSpan
	first, last sparseAnchor
	filtered    bool
	prefixes    bool
	rawBytes    uint64
}

func readSparseDirectory(raw []byte, digest v2part.Digest, desc partDescriptor) (sparseDirectory, error) {
	var d sparseDirectory
	const header = len(sparseIndexMagic) + sha256.Size
	if len(raw) < header || v2part.Digest(raw[len(sparseIndexMagic):header]) != digest {
		return d, errSparseIndex
	}
	switch string(raw[:len(sparseIndexMagic)]) {
	case sparseIndexMagic:
	case sparseFilterMagic:
		d.filtered = true
	case sparsePrefixMagic:
		d.filtered, d.prefixes = true, true
	default:
		return d, errSparseIndex
	}
	in := &sparseDirectoryReader{Reader: bytes.NewReader(raw[header:])}
	d.rawBytes = in.u()
	if d.rawBytes < uint64(len(floatIndexMagic)) || desc.SourceRows > math.MaxUint32 {
		return d, errSparseIndex
	}
	frameCount := (d.rawBytes-1)/dataBlockSize + 1
	if frameCount > uint64(in.Len()/sparseFrameBytes) {
		return d, errSparseIndex
	}
	d.frames = make([]sparseFrame, int(frameCount))
	offset := int64(len(compressedMagic))
	for i := range d.frames {
		var b [sparseFrameBytes]byte
		if _, err := io.ReadFull(in, b[:]); err != nil {
			return d, errSparseIndex
		}
		f := &d.frames[i]
		f.offset, f.size = offset+8, binary.LittleEndian.Uint32(b[:])
		if f.size == 0 || f.size > maxStoredBlockSize {
			return d, errSparseIndex
		}
		copy(f.digest[:], b[4:])
		offset = f.offset + int64(f.size)
	}
	if uint64(offset) != desc.Files[1].Bytes {
		return d, errSparseIndex
	}
	d.last = sparseAnchor{in.u(), in.u()}
	count := in.u()
	if count > desc.SourceRows || count > uint64(in.Len()/4) {
		return d, errSparseIndex
	}
	d.postings = make(map[string][]sparseSpan)
	var total uint64
	var prev sparseAnchor
	var previousMetric string
	for i := range count {
		a := sparseAnchor{in.u(), in.u()}
		rows, n := in.u(), in.u()
		if in.err != nil || n > v2part.MaxNameBytes || n > uint64(in.Len()) ||
			rows == 0 || rows > desc.SourceRows-total ||
			a.index < uint64(len(floatIndexMagic)) || a.index >= d.rawBytes ||
			a.data < uint64(len(desc.dataMagic())) || a.data >= desc.DataRawBytes ||
			i != 0 && (a.index <= prev.index || a.data <= prev.data) {
			return d, errSparseIndex
		}
		if i == 0 {
			d.first = a
			if a != (sparseAnchor{uint64(len(floatIndexMagic)), uint64(len(desc.dataMagic()))}) {
				return d, errSparseIndex
			}
		}
		b := make([]byte, int(n))
		if _, err := io.ReadFull(in, b); err != nil || !utf8.Valid(b) {
			return d, errSparseIndex
		}
		metric := string(b)
		if i != 0 {
			previous := d.postings[previousMetric]
			previous[len(previous)-1].end = a.index
		}
		span := sparseSpan{sparseAnchor: a, rows: uint32(rows)}
		if d.filtered {
			if err := span.filter.read(in); err != nil {
				return d, errSparseIndex
			}
		}
		if d.prefixes {
			if err := span.prefix.read(in); err != nil {
				return d, errSparseIndex
			}
		}
		d.postings[metric] = append(d.postings[metric], span)
		total, prev, previousMetric = total+rows, a, metric
	}
	if total != 0 {
		previous := d.postings[previousMetric]
		previous[len(previous)-1].end = d.rawBytes
	}
	if in.err != nil || in.Len() != 0 || total != desc.SourceRows {
		return d, errSparseIndex
	}
	if total == 0 {
		if d.last != (sparseAnchor{}) || d.rawBytes != uint64(len(floatIndexMagic)) || desc.DataRawBytes != uint64(len(desc.dataMagic())) {
			return d, errSparseIndex
		}
	} else if d.last.index < prev.index || d.last.index >= d.rawBytes ||
		d.last.data < prev.data || d.last.data >= desc.DataRawBytes {
		return d, errSparseIndex
	}
	return d, nil
}

func (f *spanFilter) read(in *sparseDirectoryReader) error {
	if _, err := io.ReadFull(in, f.omitted[:]); err != nil {
		return err
	}
	_, err := io.ReadFull(in, f.pairs[:])
	return err
}

type sparseDirectoryReader struct {
	*bytes.Reader
	err error
}

func (r *sparseDirectoryReader) u() uint64 {
	if r.err != nil {
		return 0
	}
	v, err := binary.ReadUvarint(r.Reader)
	r.err = err
	return v
}

// Build the directory from the checked canonical stream. Each contiguous run
// of one metric records a row count and two anchors. Frames retain the donor
// format's per-range hashes, so queries can authenticate only what they read.
func buildSparseDirectory(ctx context.Context, part *os.Root, digest v2part.Digest, desc partDescriptor) ([]byte, error) {
	built, err := deriveSparseDirectory(ctx, digest, desc, false, func(observe func([]byte, []byte, uint32) error) (*partInput, error) {
		return openPartInputWithFrames(part, desc.Files[1], floatIndexMagic, true, observe)
	})
	return built.data, err
}

type builtSparseDirectory struct {
	data        []byte
	first, last labels.Labels
}

func deriveSparseDirectory(ctx context.Context, digest v2part.Digest, desc partDescriptor, fullFrames bool,
	open func(func([]byte, []byte, uint32) error) (*partInput, error),
) (_ builtSparseDirectory, err error) {
	var built builtSparseDirectory
	var frames, spans []byte
	var rawBytes uint64
	recordFrame := func(header, stored []byte, size uint32) error {
		if rawBytes%dataBlockSize != 0 || len(frames) > maxSparseIndexBytes-sparseFrameBytes {
			return errSparseIndex
		}
		rawBytes += uint64(size)
		frames = binary.LittleEndian.AppendUint32(frames, uint32(len(stored)))
		if fullFrames {
			h := sha256.New()
			_, _ = h.Write(header)
			_, _ = h.Write(stored)
			frames = h.Sum(frames)
		} else {
			sum := sha256.Sum256(stored)
			frames = append(frames, sum[:]...)
		}
		return nil
	}
	p, err := open(recordFrame)
	if err != nil {
		return builtSparseDirectory{}, err
	}
	defer func() { err = errors.Join(err, p.close()) }()

	var anchor, last sparseAnchor
	var count, spanRows uint64
	var metric string
	filter := make(spanFilterBuilder)
	prefix := make(spanFilterBuilder)
	flush := func() {
		if spanRows != 0 {
			spans = binary.AppendUvarint(spans, anchor.index)
			spans = binary.AppendUvarint(spans, anchor.data)
			spans = binary.AppendUvarint(spans, spanRows)
			spans = appendText(spans, metric)
			if fullFrames {
				f := filter.flush()
				spans = append(spans, f.omitted[:]...)
				spans = append(spans, f.pairs[:]...)
				f = prefix.flush()
				spans = append(spans, f.omitted[:]...)
				spans = append(spans, f.pairs[:]...)
			}
			count++
		}
	}
	dataOffset := uint64(len(desc.dataMagic()))
	var order sourceRowOrder
	for range desc.SourceRows {
		if err := ctx.Err(); err != nil {
			return builtSparseDirectory{}, err
		}
		last = sparseAnchor{
			index: rawBytes - uint64(len(p.frames.raw)-p.frames.at+p.Buffered()),
			data:  dataOffset,
		}
		key, err := readSourceRowKey(p)
		if err != nil {
			return builtSparseDirectory{}, err
		}
		if order.seen && labels.Compare(order.previous, key) >= 0 {
			return builtSparseDirectory{}, errors.New("unordered source row keys")
		}
		if !order.seen {
			built.first = key
		}
		order.previous, order.seen = key, true
		run, err := readRunIndex(p, &dataOffset, desc.DataRawBytes)
		if err != nil {
			return builtSparseDirectory{}, err
		}
		if run.MinMS < desc.SourceBounds.MinTime || run.MaxMS >= desc.SourceBounds.MaxTime {
			return builtSparseDirectory{}, errSparseIndex
		}
		next := key.Get(prom.NameLabel)
		if spanRows == 0 || next != metric || fullFrames && last.index/spanFilterBytes != anchor.index/spanFilterBytes {
			flush()
			if len(spans)+len(frames) > maxSparseIndexBytes {
				return builtSparseDirectory{}, errSparseIndex
			}
			anchor, metric, spanRows = last, next, 0
		}
		if fullFrames {
			key.Range(func(label labels.Label) {
				filter.add(label)
				if len(label.Value) >= spanFilterPrefix {
					label.Value = label.Value[:spanFilterPrefix]
					prefix.add(label)
				}
			})
		}
		spanRows++
	}
	flush()
	if dataOffset != desc.DataRawBytes {
		return builtSparseDirectory{}, errSparseIndex
	}
	if err := p.finish(); err != nil {
		return builtSparseDirectory{}, err
	}
	magic := sparseIndexMagic
	if fullFrames {
		magic = sparsePrefixMagic
	}
	out := append([]byte(magic), digest[:]...)
	out = binary.AppendUvarint(out, rawBytes)
	out = append(out, frames...)
	out = binary.AppendUvarint(out, last.index)
	out = binary.AppendUvarint(out, last.data)
	out = binary.AppendUvarint(out, count)
	out = append(out, spans...)
	if len(out) > maxSparseIndexBytes {
		return builtSparseDirectory{}, fmt.Errorf("sparse directory exceeds %d bytes", maxSparseIndexBytes)
	}
	built.data, built.last = out, order.previous
	return built, ctx.Err()
}
