package prompart

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/value"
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
		Version: localFloatVersion, TimeUnit: "ms", Tenant: tenant, Group: intakeGroup,
		Source: v2part.Provenance{
			Incarnation: v2part.PartID(id), Stream: importStream, MinOrder: 1, MaxOrder: 1, Seq: 1,
		},
		SourceBounds: sourceBounds{MinTime: bounds.min, MaxTime: bounds.max},
	}
	return publishPart(ctx, dest, desc, src)
}

type floatDecoder struct {
	source   sourceBlock
	iterator chunkenc.Iterator
	samples  []sample
}

func (d *floatDecoder) read(ctx context.Context, s sourceSeries) ([]sample, error) {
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
		if enc := chunk.Encoding(); enc != chunkenc.EncXOR && enc != chunkenc.EncXOR2 {
			return nil, fmt.Errorf("unsupported TSDB chunk encoding %v in chunk %d (only float samples are supported)", enc, meta.Ref)
		}
		d.iterator = chunk.Iterator(d.iterator)
		var count int
		var prev int64
		for typ := d.iterator.Next(); typ != chunkenc.ValNone; typ = d.iterator.Next() {
			if typ != chunkenc.ValFloat {
				return nil, fmt.Errorf("unsupported TSDB sample type %v in chunk %d", typ, meta.Ref)
			}
			t, v := d.iterator.At()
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
			if len(deleted) == 0 || !deleted[0].InBounds(t) {
				d.samples = append(d.samples, sample{Timestamp: t, Value: v})
			}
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

// verifyPart reads every run back from the pinned files and scans the same
// immutable source again. Float equality compares the raw bits.
func verifyPart(ctx context.Context, p *partReader, src sourceBlock) (counts sampleCounts, err error) {
	decoder := floatDecoder{source: src}
	err = src.scan(ctx, p.desc.Tenant, p.desc.blockBounds(), func(s sourceSeries) error {
		want, err := decoder.read(ctx, s)
		if err != nil || len(want) == 0 {
			return err
		}
		got, err := p.next(s.labels)
		if err != nil {
			return err
		}
		if got.Bytes != uint64(len(want))*sampleBytes ||
			got.MinMS != want[0].Timestamp || got.MaxMS != want[len(want)-1].Timestamp {
			return errors.New("readback sample run differs from TSDB")
		}
		for _, expected := range want {
			point, err := p.point()
			if err != nil {
				return err
			}
			if point != expectedBits(expected) {
				return fmt.Errorf("readback sample bits differ at time %d", expected.Timestamp)
			}
			if point.Bits == value.StaleNaN {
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

type sampleCounts struct {
	series, samples, stale uint64
}
