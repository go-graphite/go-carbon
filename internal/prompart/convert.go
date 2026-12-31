package prompart

import (
	"context"
	"errors"
	"fmt"
	"math"
	"unsafe"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

// ImportReport describes the sealed part and its completed readback.
type ImportReport struct {
	Tenant               string    `json:"tenant"`
	Block                ulid.ULID `json:"block"`
	Part                 string    `json:"part"`
	Descriptor           string    `json:"descriptorSHA256"`
	MinTime              int64     `json:"minTime"`
	MaxTime              int64     `json:"maxTime"`
	Series               uint64    `json:"series"`
	Samples              uint64    `json:"samples"`
	Stale                uint64    `json:"stale"`
	VerifiedSeries       uint64    `json:"verifiedSeries"`
	VerifiedSamples      uint64    `json:"verifiedSamples"`
	VerifiedStale        uint64    `json:"verifiedStale"`
	SourceChunks         uint64    `json:"sourceChunks,omitempty"`
	VerifiedSourceChunks uint64    `json:"verifiedSourceChunks,omitempty"`
	PartBytes            uint64    `json:"partBytes"`
}

// SourceDataFormat selects how a local imported part seals source chunks.
type SourceDataFormat uint8

const (
	// SourceDataDefault writes compact data for new imports and preserves existing batches.
	SourceDataDefault SourceDataFormat = iota
	SourceDataCompact
	SourceDataLegacy
)

func (f SourceDataFormat) partVersion() (string, error) {
	switch f {
	case SourceDataDefault, SourceDataCompact:
		return compactSourceVersion, nil
	case SourceDataLegacy:
		return localSourceVersion, nil
	default:
		return "", fmt.Errorf("unknown source data format %d", f)
	}
}

// ImportBlock reads a closed TSDB block and publishes one verified compact part.
// The caller must keep the source immutable until it returns.
func ImportBlock(ctx context.Context, dir, tenant, dest string) (ImportReport, error) {
	return ImportBlockWithFormat(ctx, dir, tenant, dest, SourceDataDefault)
}

// ImportBlockWithFormat imports one verified part in the requested format.
func ImportBlockWithFormat(ctx context.Context, dir, tenant, dest string, format SourceDataFormat) (report ImportReport, err error) {
	version, err := format.partVersion()
	if err != nil {
		return report, err
	}
	if err := validateSourceTenant(tenant); err != nil {
		return report, err
	}
	if err := ctx.Err(); err != nil {
		return report, err
	}
	src, id, bounds, err := readSourceBlock(dir)
	if err != nil {
		return report, err
	}
	defer src.close()
	return publishPart(ctx, dest, sourceDescriptor(tenant, id, bounds, version), src)
}

func sourceDescriptor(tenant string, id ulid.ULID, bounds blockBounds, version string) partDescriptor {
	return partDescriptor{
		Version: version, TimeUnit: "ms", Tenant: tenant, Group: intakeGroup,
		Source: v2part.Provenance{
			Incarnation: v2part.PartID(id), Stream: importStream, MinOrder: 1, MaxOrder: 1, Seq: 1,
		},
		SourceBounds: sourceBounds{MinTime: bounds.min, MaxTime: bounds.max},
	}
}

type sampleDecoder struct {
	memory           *selectmem.Lease
	borrowHistograms bool
	histogramBytes   int64
	source           sourceBlock
	prepared         sourceRun
	samples          []sample
}

func (d *sampleDecoder) releaseMemory() {
	if d.memory != nil {
		n := int64(cap(d.samples)) * int64(unsafe.Sizeof(sample{}))
		d.samples = nil
		d.memory.Release(n + d.histogramBytes)
	}
}

func (d *sampleDecoder) read(ctx context.Context, s sourceSeries) ([]sample, error) {
	if err := d.source.prepareSourceRun(ctx, s, &d.prepared); err != nil {
		return nil, err
	}
	return d.decode(ctx, d.prepared)
}

func (d *sampleDecoder) decode(ctx context.Context, run sourceRun) ([]sample, error) {
	clear(d.samples)
	d.samples = d.samples[:0]
	if d.histogramBytes != 0 {
		d.memory.Release(d.histogramBytes)
		d.histogramBytes = 0
	}
	deleted := run.deleted
	var it chunkenc.Iterator
	for _, chunk := range run.chunks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var err error
		it, deleted, err = d.appendChunk(ctx, chunk, it, deleted)
		if err != nil {
			return nil, fmt.Errorf("decode source chunk %d: %w", chunk.Ref, err)
		}
	}
	return d.samples, nil
}

func (d *sampleDecoder) appendChunk(ctx context.Context, chunk sourceChunk, it chunkenc.Iterator, deleted tombstones.Intervals) (
	result chunkenc.Iterator, remainder tombstones.Intervals, err error,
) {
	return scanSourceChunk(chunk, it, deleted, func(it chunkenc.Iterator, typ chunkenc.ValueType) error {
		if err := selectmem.Grow(ctx, d.memory, &d.samples, 1); err != nil {
			return err
		}
		point := sampleFromIterator(it, typ)
		if d.memory != nil && point.Histogram != nil {
			// Iterator-owned histogram arrays can detach at the next
			// sample. Keep the charge for rows that retain the pointers.
			n := selectHistogramMemory(point.Histogram)
			if err := d.memory.Charge(ctx, n); err != nil {
				return err
			}
			if d.borrowHistograms {
				d.histogramBytes += n
			}
		}
		d.samples = append(d.samples, point)
		return nil
	})
}

// scanSourceChunk checks the encoded sample stream against the verified index.
func scanSourceChunk(chunk sourceChunk, it chunkenc.Iterator, deleted tombstones.Intervals,
	visit func(chunkenc.Iterator, chunkenc.ValueType) error) (
	result chunkenc.Iterator, remainder tombstones.Intervals, err error,
) {
	// Some chunk decoders assume a valid encoding header.
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("invalid encoded TSDB chunk: %v", p)
		}
	}()

	it = chunk.Chunk.Iterator(it)
	var count int
	var prev int64
	for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
		t := it.AtT()
		if t < chunk.MinTime || t > chunk.MaxTime {
			return nil, nil, fmt.Errorf("sample %d outside indexed chunk bounds [%d, %d]", t, chunk.MinTime, chunk.MaxTime)
		}
		if count == 0 && t != chunk.MinTime {
			return nil, nil, errors.New("first sample does not match indexed chunk bounds")
		}
		if count > 0 && t <= prev {
			return nil, nil, errors.New("unordered TSDB samples")
		}
		count++
		prev = t
		var removed bool
		deleted, removed = advanceSourceDeletions(deleted, t)
		if removed {
			continue
		}
		if err := visit(it, typ); err != nil {
			return nil, nil, err
		}
	}
	if err := it.Err(); err != nil {
		return nil, nil, err
	}
	if count == 0 || count != chunk.Chunk.NumSamples() {
		return nil, nil, errors.New("invalid sample count")
	}
	if prev != chunk.MaxTime {
		return nil, nil, errors.New("last sample does not match indexed chunk bounds")
	}
	return it, deleted, nil
}

func advanceSourceDeletions(deleted tombstones.Intervals, t int64) (tombstones.Intervals, bool) {
	for len(deleted) != 0 && t > deleted[0].Maxt {
		deleted = deleted[1:]
	}
	return deleted, len(deleted) != 0 && deleted[0].InBounds(t)
}

func sampleFromIterator(it chunkenc.Iterator, typ chunkenc.ValueType) sample {
	point := sample{Timestamp: it.AtT(), StartTimestamp: it.AtST()}
	switch typ {
	case chunkenc.ValFloat:
		_, point.Value = it.At()
	case chunkenc.ValHistogram:
		_, h := it.AtHistogram(nil)
		point.Histogram = &histogramwire.Histogram{Timestamp: point.Timestamp, Int: h}
	case chunkenc.ValFloatHistogram:
		_, h := it.AtFloatHistogram(nil)
		point.Histogram = &histogramwire.Histogram{Timestamp: point.Timestamp, Float: h}
	default:
		panic(fmt.Sprintf("unsupported TSDB sample type %v", typ))
	}
	return point
}

func selectHistogramMemory(h *histogramwire.Histogram) int64 {
	n := int64(unsafe.Sizeof(*h))
	if p := h.Int; p != nil {
		return n + int64(unsafe.Sizeof(*p)) + 8*int64(cap(p.PositiveSpans)+cap(p.NegativeSpans)+
			cap(p.PositiveBuckets)+cap(p.NegativeBuckets)+cap(p.CustomValues))
	}
	p := h.Float
	return n + int64(unsafe.Sizeof(*p)) + 8*int64(cap(p.PositiveSpans)+cap(p.NegativeSpans)+
		cap(p.PositiveBuckets)+cap(p.NegativeBuckets)+cap(p.CustomValues))
}

// runByteLimit bounds the native wire size using the original TSDB samples.
// A scalar fits in 32 bytes including its frame overhead. A histogram adds
// at most 14 bytes per span and 10 bytes per bucket or custom bound.
func runByteLimit(points []sample) uint64 {
	limit := uint64(len(points)) * 32
	for _, p := range points {
		if p.Histogram == nil {
			continue
		}
		limit += 96
		if h := p.Histogram.Int; h != nil {
			limit += 14*(uint64(len(h.PositiveSpans))+uint64(len(h.NegativeSpans))) +
				10*(uint64(len(h.PositiveBuckets))+uint64(len(h.NegativeBuckets))+uint64(len(h.CustomValues)))
		} else {
			h := p.Histogram.Float
			limit += 14*(uint64(len(h.PositiveSpans))+uint64(len(h.NegativeSpans))) +
				10*(uint64(len(h.PositiveBuckets))+uint64(len(h.NegativeBuckets))+uint64(len(h.CustomValues)))
		}
	}
	return limit
}

// verifyPart compares the complete readback to a second scan of the immutable
// source. Float and histogram equality compare the raw bits.
func verifyPart(ctx context.Context, p *partReader, src sourceBlock) (counts sampleCounts, err error) {
	decoder := sampleDecoder{source: src}
	var readback sampleDecoder
	var sealed sourceRun
	err = src.scan(ctx, p.desc.Tenant, p.desc.blockBounds(), func(s sourceSeries) error {
		want, err := decoder.read(ctx, s)
		if err != nil {
			return err
		}
		sourceFormat := p.desc.isSource()
		if sourceFormat && len(s.chunks) == 0 || !sourceFormat && len(want) == 0 {
			return nil
		}
		r, err := p.next(s.labels)
		if err != nil {
			return err
		}
		var got []sample
		if sourceFormat {
			if err := p.readSourceRun(r, &sealed); err != nil {
				return err
			}
			if !equalSourceRun(decoder.prepared, sealed) {
				return errors.New("readback source chunk provenance differs from TSDB")
			}
			got, err = readback.decode(ctx, sealed)
			counts.sourceRows++
			counts.sourceChunks += uint64(len(sealed.chunks))
		} else {
			got, err = p.readRun(r, len(want), runByteLimit(want))
		}
		if err != nil {
			return err
		}
		if len(got) != len(want) {
			return errors.New("readback sample count differs from TSDB")
		}
		for i, expected := range want {
			point := got[i]
			if point.Timestamp != expected.Timestamp || sourceFormat && point.StartTimestamp != expected.StartTimestamp || !equalSampleValue(point, expected) {
				return fmt.Errorf("readback sample differs at time %d", expected.Timestamp)
			}
		}
		counts.addSamples(got)
		return nil
	})
	if err != nil {
		return counts, err
	}
	if !counts.match(p.desc) {
		return counts, errors.New("readback counts differ from descriptor")
	}
	return counts, p.finish()
}

func equalSampleValue(a, b sample) bool {
	if a.Histogram == nil || b.Histogram == nil {
		return a.Histogram == nil && b.Histogram == nil && math.Float64bits(a.Value) == math.Float64bits(b.Value)
	}
	return a.Histogram.Equal(*b.Histogram)
}

type sampleCounts struct {
	series, samples, stale   uint64
	sourceRows, sourceChunks uint64
}

func (c *sampleCounts) addSamples(points []sample) {
	if len(points) == 0 {
		return
	}
	c.series++
	c.samples += uint64(len(points))
	for _, p := range points {
		if staleSample(p) {
			c.stale++
		}
	}
}

func (c sampleCounts) match(d partDescriptor) bool {
	return c == (sampleCounts{
		series: d.Series, samples: d.Samples, stale: d.Stale,
		sourceRows: d.SourceRows, sourceChunks: d.SourceChunks,
	})
}
