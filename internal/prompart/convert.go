package prompart

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

// ImportReport describes the sealed part and its completed readback.
type ImportReport struct {
	Tenant          string    `json:"tenant"`
	Block           ulid.ULID `json:"block"`
	Part            string    `json:"part"`
	Descriptor      string    `json:"descriptorSHA256"`
	MinTime         int64     `json:"minTime"`
	MaxTime         int64     `json:"maxTime"`
	Series          uint64    `json:"series"`
	Samples         uint64    `json:"samples"`
	Stale           uint64    `json:"stale"`
	VerifiedSeries  uint64    `json:"verifiedSeries"`
	VerifiedSamples uint64    `json:"verifiedSamples"`
	VerifiedStale   uint64    `json:"verifiedStale"`
	PartBytes       uint64    `json:"partBytes"`
}

// ImportBlock reads a closed TSDB block and publishes exactly one verified
// part at dest. The caller must keep the source immutable until it returns.
func ImportBlock(ctx context.Context, dir, tenant, dest string) (report ImportReport, err error) {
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
	desc := partDescriptor{
		Version: localNativeVersion, TimeUnit: "ms", Tenant: tenant, Group: intakeGroup,
		Source: v2part.Provenance{
			Incarnation: v2part.PartID(id), Stream: importStream, MinOrder: 1, MaxOrder: 1, Seq: 1,
		},
		SourceBounds: sourceBounds{MinTime: bounds.min, MaxTime: bounds.max},
	}
	return publishPart(ctx, dest, desc, src)
}

type sampleDecoder struct {
	source   sourceBlock
	iterator chunkenc.Iterator
	samples  []sample
}

func (d *sampleDecoder) read(ctx context.Context, s sourceSeries) ([]sample, error) {
	clear(d.samples)
	d.samples = d.samples[:0]
	deleted, err := d.source.deletions.Get(s.ref)
	if err != nil {
		return nil, err
	}
	for _, meta := range s.chunks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		chunk, iterable, err := d.source.chunks.ChunkOrIterable(meta)
		if err != nil {
			return nil, fmt.Errorf("read chunk %d: %w", meta.Ref, err)
		}
		if iterable != nil || chunk == nil {
			return nil, fmt.Errorf("unsupported TSDB iterable chunk %d", meta.Ref)
		}
		d.iterator = chunk.Iterator(d.iterator)
		var count int
		var prev int64
		for typ := d.iterator.Next(); typ != chunkenc.ValNone; typ = d.iterator.Next() {
			t := d.iterator.AtT()
			if t < meta.MinTime || t > meta.MaxTime {
				return nil, fmt.Errorf("sample %d outside indexed chunk bounds [%d, %d]", t, meta.MinTime, meta.MaxTime)
			}
			if count > 0 && t <= prev {
				return nil, errors.New("unordered TSDB samples")
			}
			count++
			prev = t
			for len(deleted) != 0 && t > deleted[0].Maxt {
				deleted = deleted[1:]
			}
			if len(deleted) != 0 && deleted[0].InBounds(t) {
				continue
			}
			point := sample{Timestamp: t}
			switch typ {
			case chunkenc.ValFloat:
				_, point.Value = d.iterator.At()
			case chunkenc.ValHistogram:
				_, h := d.iterator.AtHistogram(nil)
				point.Histogram = &histogramwire.Histogram{Timestamp: t, Int: h}
			case chunkenc.ValFloatHistogram:
				_, h := d.iterator.AtFloatHistogram(nil)
				point.Histogram = &histogramwire.Histogram{Timestamp: t, Float: h}
			default:
				return nil, fmt.Errorf("unsupported TSDB sample type %v in chunk %d", typ, meta.Ref)
			}
			d.samples = append(d.samples, point)
		}
		if err := d.iterator.Err(); err != nil {
			return nil, fmt.Errorf("decode chunk %d: %w", meta.Ref, err)
		}
		if count == 0 || count != chunk.NumSamples() {
			return nil, fmt.Errorf("invalid sample count in chunk %d", meta.Ref)
		}
	}
	return d.samples, nil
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
	err = src.scan(ctx, p.desc.Tenant, p.desc.blockBounds(), func(s sourceSeries) error {
		want, err := decoder.read(ctx, s)
		if err != nil || len(want) == 0 {
			return err
		}
		r, err := p.next(s.labels)
		if err != nil {
			return err
		}
		got, err := p.readRun(r, len(want), runByteLimit(want))
		if err != nil {
			return err
		}
		for i, expected := range want {
			point := got[i]
			if point.Timestamp != expected.Timestamp || !equalSampleValue(point, expected) {
				return fmt.Errorf("readback sample differs at time %d", expected.Timestamp)
			}
			if point.stale() {
				counts.stale++
			}
		}
		counts.series++
		counts.samples += uint64(len(want))
		return nil
	})
	if err != nil {
		return counts, err
	}
	if counts != (sampleCounts{p.desc.Series, p.desc.Samples, p.desc.Stale}) {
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
	series, samples, stale uint64
}
