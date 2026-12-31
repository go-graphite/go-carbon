package prompart

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart/internal/promcodec"
	"github.com/prometheus/prometheus/model/value"
)

const (
	floatDataMagic  = "GCPR-F01"
	floatIndexMagic = "GCPIDXF1"
	rawDataMagic    = "GCPR\x01"
	sampleBytes     = 16
	partIOBuffer    = 256 << 10
	sampleWindowMS  = 2 * 60 * 60 * 1000

	floatFrame     = 0
	histogramFrame = 1
)

type sample = prom.SelectSample

func staleSample(s sample) bool {
	if s.Histogram == nil {
		return value.IsStaleNaN(s.Value)
	}
	if s.Histogram.Int != nil {
		return value.IsStaleNaN(s.Histogram.Int.Sum)
	}
	return value.IsStaleNaN(s.Histogram.Float.Sum)
}

type run struct {
	Offset, Bytes uint64
	MinMS, MaxMS  int64
}

// partBuilder seals runs in source index order. Sample bytes and the run
// directory are streamed separately so only the current row is in memory.
type partBuilder struct {
	data, index  io.Writer
	desc         partDescriptor
	dataRow, row []byte
	sourceWriter sourceChunkWriter
}

func (b *partBuilder) prepareSourceRow(labels []prom.Label, src sourceRun) error {
	b.row = appendSourceRowKey(b.row[:0], labels)
	return b.prepareSourceRun(src)
}

func (b *partBuilder) prepareSourceRun(src sourceRun) error {
	if len(b.row) > v2part.MaxNameBytes {
		return errors.New("source row key exceeds limit")
	}
	b.dataRow = b.sourceWriter.appendRun(b.dataRow[:0], src, &b.desc)
	r := run{b.desc.DataRawBytes, uint64(len(b.dataRow)), src.chunks[0].MinTime, src.chunks[len(src.chunks)-1].MaxTime}
	b.row = appendRunIndex(b.row, r)
	return nil
}

func (b *partBuilder) writeSourceRow(src sourceRun, points []sample) error {
	if _, err := b.data.Write(b.dataRow); err != nil {
		return err
	}
	if _, err := b.index.Write(b.row); err != nil {
		return err
	}
	b.desc.DataRawBytes += uint64(len(b.dataRow))
	b.desc.SourceRows++
	b.desc.SourceChunks += uint64(len(src.chunks))
	b.recordSamples(points)
	return nil
}

func (b *partBuilder) recordSamples(samples []sample) {
	if len(samples) == 0 {
		return
	}
	b.recordSampleBounds(samples[0].Timestamp, samples[len(samples)-1].Timestamp, len(samples))
	for _, s := range samples {
		if staleSample(s) {
			b.desc.Stale++
		}
	}
}

func (b *partBuilder) recordSampleBounds(first, last int64, count int) {
	if b.desc.Series == 0 {
		b.desc.MinMS, b.desc.MaxMS = first, last
	} else {
		b.desc.MinMS = min(b.desc.MinMS, first)
		b.desc.MaxMS = max(b.desc.MaxMS, last)
	}
	b.desc.Series++
	b.desc.Samples += uint64(count)
}

// Each frame carries one native histogram or up to 128 consecutive scalar
// samples from a single two-hour window, matching the native run format.
func appendSeriesRun(data []byte, samples []sample) ([]byte, error) {
	var points [promcodec.MaxSamples]promcodec.Point
	for len(samples) != 0 {
		first := samples[0]
		if first.Histogram != nil {
			encoded, err := first.Histogram.Marshal()
			if err != nil {
				return nil, err
			}
			data = appendRunFrame(data, histogramFrame, encoded)
			samples = samples[1:]
			continue
		}
		window := first.Timestamp / sampleWindowMS
		n := 0
		for _, next := range samples[:min(len(samples), len(points))] {
			if next.Histogram != nil || next.Timestamp/sampleWindowMS != window {
				break
			}
			points[n] = promcodec.Point{Timestamp: next.Timestamp, Value: next.Value}
			n++
		}
		encoded, err := promcodec.Encode(points[:n], promcodec.PromPacked)
		if err != nil {
			return nil, err
		}
		data = appendRunFrame(data, floatFrame, encoded)
		samples = samples[n:]
	}
	return data, nil
}

// A scalar seal already owns codec points. Keep the same two-hour cuts
// without copying them through the mixed sample representation.
func appendScalarSeriesRun(dst []byte, points []promcodec.Point) ([]byte, error) {
	for len(points) != 0 {
		window := points[0].Timestamp / sampleWindowMS
		n := 1
		for n < len(points) && n < promcodec.MaxSamples && points[n].Timestamp/sampleWindowMS == window {
			n++
		}
		if n == 1 {
			at := len(dst)
			dst = append(dst, floatFrame, 0)
			dst = promcodec.AppendPackedPoint(dst, points[0])
			// A single point always fits under the one-byte length limit.
			dst[at+1] = byte(len(dst) - at - 2)
		} else {
			frame, err := promcodec.Encode(points[:n], promcodec.PromPacked)
			if err != nil {
				return nil, err
			}
			dst = appendRunFrame(dst, floatFrame, frame)
		}
		points = points[n:]
	}
	return dst, nil
}

func appendRunFrame(data []byte, kind byte, payload []byte) []byte {
	data = append(data, kind)
	data = binary.AppendUvarint(data, uint64(len(payload)))
	return append(data, payload...)
}

func runFrame(b []byte) (kind byte, payload, rest []byte, err error) {
	if len(b) < 2 {
		return 0, nil, nil, errors.New("truncated sample frame")
	}
	size, n := binary.Uvarint(b[1:])
	if n <= 0 || size == 0 || size > uint64(len(b)-1-n) {
		return 0, nil, nil, errors.New("invalid sample frame length")
	}
	end := 1 + n + int(size)
	return b[0], b[1+n : end], b[end:], nil
}

func decodeNativeRun(data []byte, count int, dst []sample) ([]sample, error) {
	var scratch [promcodec.MaxSamples]promcodec.Point
	for len(data) != 0 {
		kind, payload, rest, err := runFrame(data)
		if err != nil {
			return nil, err
		}
		if len(dst) == count {
			return nil, errors.New("too many samples in native run")
		}
		switch kind {
		case floatFrame:
			points, err := promcodec.DecodeInto(payload, scratch[:])
			if err != nil {
				return nil, err
			}
			if len(points) > count-len(dst) {
				return nil, errors.New("too many samples in scalar frame")
			}
			for _, point := range points {
				dst = append(dst, sample{Timestamp: point.Timestamp, Value: point.Value})
			}
		case histogramFrame:
			h := new(histogramwire.Histogram)
			if err := h.Unmarshal(payload); err != nil {
				return nil, err
			}
			dst = append(dst, sample{Timestamp: h.Timestamp, Histogram: h})
		default:
			return nil, errors.New("unsupported sample frame kind")
		}
		data = rest
	}
	return dst, nil
}

func appendText(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func appendRunIndex(b []byte, r run) []byte {
	b = binary.AppendUvarint(b, r.Offset)
	b = binary.AppendUvarint(b, r.Bytes)
	b = binary.AppendVarint(b, r.MinMS)
	return binary.AppendVarint(b, r.MaxMS)
}

type partObject struct {
	*bufio.Writer
	f    *os.File
	hash hash.Hash
	n    uint64
}

func createPartObject(root *os.Root, name, magic string) (*partObject, error) {
	f, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	h := sha256.New()
	o := &partObject{Writer: bufio.NewWriterSize(io.MultiWriter(f, h), partIOBuffer), f: f, hash: h}
	if _, err := o.Write([]byte(magic)); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return o, nil
}

func (o *partObject) Write(p []byte) (int, error) {
	n, err := o.Writer.Write(p)
	o.n += uint64(n)
	return n, err
}

func (o *partObject) seal(name string) (blob, error) {
	if err := o.Flush(); err != nil {
		return blob{}, fmt.Errorf("flush %s: %w", name, err)
	}
	if err := filesync.File(o.f); err != nil {
		return blob{}, err
	}
	var f blob
	f.Name, f.Bytes = name, o.n
	o.hash.Sum(f.SHA256[:0])
	return f, nil
}
