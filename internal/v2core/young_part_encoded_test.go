package v2core

import (
	"errors"

	"github.com/cockroachdb/pebble/sstable"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// The replay overlay provides the native seal writer with a RAM sink and
// disables zstd. The buffer holds the actual data blocks and SST index, plus
// trailers, properties and footer for the unchanged Pebble reader.
var writeYoungEncoded func(string, plannedRollupPart, *[]byte) (v2part.Descriptor, error)

func retainYoungEncoded(plan plannedRollupPart) (youngPart, error) {
	if writeYoungEncoded == nil {
		return youngPart{}, errors.New("encoded replay requires the young replay overlay")
	}
	var p youngPart
	d, err := writeYoungEncoded("", plan, &p.encoded)
	p.descriptor = d
	return p, err
}

func (p *youngPart) openEncoded(output v2part.PartID, pool *sstable.BufferPool) (*mergeCursor, error) {
	r, err := sstable.NewMemReader(p.encoded, sstable.ReaderOptions{})
	if err != nil {
		return nil, err
	}
	var walked uint64
	it, err := r.NewCompactionIter(&walked, sstable.TrivialReaderProvider{Reader: r}, pool)
	if err != nil {
		return nil, errors.Join(err, r.Close())
	}
	return &mergeCursor{reader: r, cursor: newHeaderCursor(&tableCursor{it: it}, nil), part: output, seq: p.descriptor.Source.Seq}, nil
}

func (p *youngPart) encodedMetric(shard uint16, local uint32) (rows []sealrollup.Record, md RollupMetadata, found bool, err error) {
	r, err := sstable.NewMemReader(p.encoded, sstable.ReaderOptions{})
	if err != nil {
		return nil, md, false, err
	}
	defer func() { err = errors.Join(err, r.Close()) }()
	it, err := r.NewIter(nil, nil)
	if err != nil {
		return nil, md, false, err
	}
	c := newHeaderCursor(&tableCursor{it: it}, nil)
	defer func() { err = errors.Join(err, c.Close()) }()
	scope := p.descriptor.Scope
	start, err := v2part.Encode(v2part.Key{
		Group: scope.Group, Part: scope.Part, Partition: scope.Partition,
		ByID: true, VShard: shard, Local: local,
	})
	if err != nil {
		return nil, md, false, err
	}
	var block []sealrollup.Record
	for valid := c.SeekGE(start); valid; valid = c.Next() {
		k, _, err := decodeMergeKey(c.Key(), scope.Group)
		if err != nil {
			return nil, md, false, err
		}
		if k.VShard != shard || k.Local != local {
			break
		}
		if k.Archive == v2part.MetadataArchive {
			md, _, err = decodeRollupMetadataHeader(c.Value())
			return rows, md, true, err
		}
		block, err = v2part.DecodeRecordsInto(block[:0], k.Archive, k.BlockStart, c.Value())
		if err != nil {
			return nil, md, false, err
		}
		rows = append(rows, block...)
	}
	if err = c.Error(); err == nil && len(rows) != 0 {
		err = errors.New("encoded young metric lacks metadata")
	}
	return nil, md, false, err
}
