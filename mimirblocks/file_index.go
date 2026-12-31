package mimirblocks

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"sort"
	"unsafe"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/encoding"
	"github.com/prometheus/prometheus/tsdb/index"
)

// Keep the sampling density of the Prometheus reader. An anchor is a
// position in the uint32-sized postings table, whose values are already mmap'd.
const filePostingStride = 32

type filePostingRange struct {
	anchors []uint32
	end     uint32
}

type mappedFileIndex struct {
	data        mappedBytes
	table       []byte
	postings    map[string]filePostingRange
	symbols     *index.Symbols
	nameSymbols map[uint32]string
	labelTable  *labels.SymbolTable
	decoder     index.Decoder
}

func newFileBlockIndex(data mappedBytes) (blockIndex, error) {
	if len(data) < index.HeaderLen || binary.BigEndian.Uint32(data) != index.MagicIndex {
		return nil, fmt.Errorf("invalid TSDB index header")
	}
	version := int(data[4])
	if version != index.FormatV2 && version != index.FormatV3 {
		// In v1, the postings table is unsorted and series references are
		// byte offsets. Preserve the upstream reader for that format.
		reader, err := index.NewReader(data, index.DecodePostingsRaw)
		if err != nil {
			return nil, err
		}
		return fileIndex{reader}, nil
	}
	toc, err := index.NewTOCFromByteSlice(data)
	if err != nil {
		return nil, fmt.Errorf("read TOC: %w", err)
	}
	if toc.Symbols >= uint64(len(data)) || toc.PostingsTable >= uint64(len(data)) {
		return nil, encoding.ErrInvalidSize
	}
	symbols, err := index.NewSymbols(data, version, int(toc.Symbols))
	if err != nil {
		return nil, fmt.Errorf("read symbols: %w", err)
	}
	table := encoding.NewDecbufAt(data, int(toc.PostingsTable), nil)
	if err := table.Err(); err != nil {
		return nil, fmt.Errorf("read postings table: %w", err)
	}
	f := &mappedFileIndex{
		data:       data,
		table:      table.Get(),
		postings:   make(map[string]filePostingRange),
		symbols:    symbols,
		labelTable: labels.NewSymbolTable(),
	}

	var prev []byte
	var group filePostingRange
	count := 0
	// ReadPostingsOffsetTable verifies the table CRC before exposing positions.
	err = index.ReadPostingsOffsetTable(data, toc.PostingsTable, func(name, _ []byte, _ uint64, pos int) error {
		if count != 0 && !bytes.Equal(name, prev) {
			group.end = uint32(pos)
			f.postings[string(prev)] = group
			group = filePostingRange{}
			count = 0
		}
		if count%filePostingStride == 0 {
			group.anchors = append(group.anchors, uint32(pos))
			prev = name
		}
		count++
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read postings table: %w", err)
	}
	if count != 0 {
		group.end = uint32(len(f.table))
		f.postings[string(prev)] = group
	}
	f.nameSymbols = make(map[uint32]string, len(f.postings))
	for name := range f.postings {
		if name == "" {
			continue
		}
		ref, err := symbols.ReverseLookup(name)
		if err != nil {
			return nil, fmt.Errorf("reverse symbol lookup: %w", err)
		}
		f.nameSymbols[ref] = name
	}
	f.decoder.LookupSymbol = func(_ context.Context, ref uint32) (string, error) {
		if name, ok := f.nameSymbols[ref]; ok {
			return name, nil
		}
		return f.symbols.Lookup(ref)
	}
	return f, nil
}

func nextFilePosting(d *encoding.Decbuf) ([]byte, uint64) {
	d.Uvarint()      // Key count, validated at open.
	d.UvarintBytes() // Label name.
	value := d.UvarintBytes()
	return value, d.Uvarint64()
}

func (f *mappedFileIndex) decodePostings(off uint64) (index.Postings, error) {
	if off >= uint64(len(f.data)) {
		return nil, encoding.ErrInvalidSize
	}
	_, p, err := index.DecodePostingsRaw(encoding.NewDecbufAt(f.data, int(off), crcTable))
	return p, err
}

func (f *mappedFileIndex) Postings(ctx context.Context, name string, values ...string) (index.Postings, error) {
	group := f.postings[name]
	if len(group.anchors) == 0 || len(values) == 0 {
		return index.EmptyPostings(), nil
	}
	slices.Sort(values)
	sets := make([]index.Postings, 0, len(values))
	for len(values) > 0 {
		i := sort.Search(len(group.anchors), func(i int) bool {
			d := encoding.Decbuf{B: f.table[group.anchors[i]:group.end]}
			value, _ := nextFilePosting(&d)
			return string(value) > values[0]
		})
		end := group.end
		if i < len(group.anchors) {
			end = group.anchors[i]
		}
		start := group.anchors[max(0, i-1)]
		if i == 0 {
			// Values below the first anchor cannot match. Avoid reading
			// the table again until we have a value in the indexed range.
			d := encoding.Decbuf{B: f.table[start:group.end]}
			first, _ := nextFilePosting(&d)
			for len(values) > 0 && values[0] < string(first) {
				values = values[1:]
			}
			continue
		}
		d := encoding.Decbuf{B: f.table[start:end]}
		for len(values) > 0 && d.Len() > 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			value, off := nextFilePosting(&d)
			if err := d.Err(); err != nil {
				return nil, err
			}
			for len(values) > 0 && values[0] <= string(value) {
				if values[0] == string(value) {
					p, err := f.decodePostings(off)
					if err != nil {
						return nil, err
					}
					sets = append(sets, p)
				}
				values = values[1:]
			}
		}
		if i == len(group.anchors) {
			break
		}
		// Between adjoining ranges, missing values can fall after the
		// current range's last entry and before the next anchor.
		d = encoding.Decbuf{B: f.table[end:group.end]}
		next, _ := nextFilePosting(&d)
		for len(values) > 0 && values[0] < string(next) {
			values = values[1:]
		}
	}
	return index.Merge(ctx, sets...), nil
}

func (f *mappedFileIndex) walkLabelValues(ctx context.Context, name string, visit func([]byte, uint64) error) error {
	group := f.postings[name]
	if len(group.anchors) == 0 {
		return nil
	}
	d := encoding.Decbuf{B: f.table[group.anchors[0]:group.end]}
	for d.Len() > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		value, off := nextFilePosting(&d)
		if err := d.Err(); err != nil {
			return err
		}
		if err := visit(value, off); err != nil {
			return err
		}
	}
	return nil
}

func (f *mappedFileIndex) PostingsForLabelMatching(ctx context.Context, name string, match func(string) bool) index.Postings {
	var sets []index.Postings
	err := f.walkLabelValues(ctx, name, func(value []byte, off uint64) error {
		// The internal matcher uses this view only for the duration of the
		// call. The enclosing block visit holds the mapping throughout.
		if !match(unsafe.String(unsafe.SliceData(value), len(value))) {
			return nil
		}
		p, err := f.decodePostings(off)
		if err == nil {
			sets = append(sets, p)
		}
		return err
	})
	if err != nil {
		return index.ErrPostings(err)
	}
	return index.Merge(ctx, sets...)
}

func (f *mappedFileIndex) Labels(ctx context.Context, name string) ([]string, error) {
	if name == "" {
		names := make([]string, 0, len(f.postings))
		for name := range f.postings {
			if name != "" {
				names = append(names, name)
			}
		}
		slices.Sort(names)
		return names, nil
	}
	var values []string
	err := f.walkLabelValues(ctx, name, func(value []byte, _ uint64) error {
		// Labels can outlive the snapshot that supplied them.
		values = append(values, string(value))
		return nil
	})
	return values, err
}

func (f *mappedFileIndex) Series(_ context.Context, ref storage.SeriesRef, builder *labels.ScratchBuilder, metas *[]chunks.Meta) error {
	const alignment = 16
	if uint64(ref) > uint64(len(f.data)/alignment) {
		return encoding.ErrInvalidSize
	}
	d := encoding.NewDecbufUvarintAt(f.data, int(ref)*alignment, crcTable)
	if err := d.Err(); err != nil {
		return err
	}
	builder.SetSymbolTable(f.labelTable)
	builder.Reset()
	if err := f.decoder.Series(d.Get(), builder, metas); err != nil {
		return fmt.Errorf("read series: %w", err)
	}
	return nil
}

// Block owns the mapping and releases it after the index.
func (*mappedFileIndex) Close() error { return nil }
