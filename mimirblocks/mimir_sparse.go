package mimirblocks

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strings"

	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	mimirSparseName = "sparse-index-header"
	// Independently cap the gzip expansion and the encoded cache entry.
	maxMimirSparseDecoded = 64 << 20
	sparseProbeBytes      = 64 << 10
)

var errMimirSparse = errors.New("invalid Mimir sparse index header")

func listedMimirSparseSize(raw []byte) int64 {
	// This is optional metadata. Unrecognized or ambiguous file entries
	// must leave the block on the normal scan path.
	var meta struct {
		Thanos struct {
			Files []struct {
				Path string `json:"rel_path"`
				Size int64  `json:"size_bytes"`
			} `json:"files"`
		} `json:"thanos"`
	}
	if json.Unmarshal(raw, &meta) != nil {
		return 0
	}
	var size int64
	for _, file := range meta.Thanos.Files {
		if file.Path == mimirSparseName {
			if size != 0 || file.Size <= 0 {
				return 0
			}
			size = file.Size
		}
	}
	return size
}

func tryMimirSparseHeader(ctx context.Context, o *remoteObject, size, budget int64) *sparseHeader {
	key := path.Join(path.Dir(o.key), mimirSparseName)
	var err error
	if size > maxObjectRead {
		err = fmt.Errorf("advertised size %d exceeds read limit", size)
	} else {
		var data []byte
		data, err = o.bucket.Get(ctx, key, 0, -1)
		if err == nil && int64(len(data)) != size {
			err = fmt.Errorf("size %d differs from advertised %d", len(data), size)
		}
		if err == nil {
			var h *sparseHeader
			h, err = convertMimirSparseHeader(ctx, o, data, budget)
			if err == nil {
				o.bucket.mimirSparseHits.Add(1)
				return h
			}
		}
	}
	total := o.bucket.mimirSparseFallbacks.Add(1)
	zapwriter.Logger("mimirblocks").Warn("Scanning index after Mimir sparse header miss",
		zap.String("object", key), zap.Uint64("sparse_header_fallbacks_total", total), zap.Error(err))
	return nil
}

// mimirWire reads only the two protobuf wire types used by the Mimir 3.0
// artifact. Unknown fields cause a scan so a future format cannot silently
// change the meaning of an accepted header.
type mimirWire []byte

type mimirField struct {
	number protowire.Number
	value  uint64
	data   []byte
}

func (w *mimirWire) next() (mimirField, error) {
	number, typ, n := protowire.ConsumeTag(*w)
	if n < 0 {
		return mimirField{}, errMimirSparse
	}
	src := (*w)[n:]
	f := mimirField{number: number}
	switch typ {
	case protowire.VarintType:
		f.value, n = protowire.ConsumeVarint(src)
	case protowire.BytesType:
		f.data, n = protowire.ConsumeBytes(src)
	default:
		return mimirField{}, errMimirSparse
	}
	if n < 0 {
		return mimirField{}, errMimirSparse
	}
	*w = src[n:]
	return f, nil
}

func mimirHeaderFields(data []byte) (symbols, postings mimirWire, err error) {
	wire := mimirWire(data)
	for len(wire) > 0 {
		f, err := wire.next()
		if err != nil {
			return nil, nil, err
		}
		switch {
		case f.number == 1 && f.data != nil && symbols == nil:
			symbols = f.data
		case f.number == 2 && f.data != nil && postings == nil:
			postings = f.data
		default:
			return nil, nil, errMimirSparse
		}
	}
	if symbols == nil || postings == nil {
		return nil, nil, errMimirSparse
	}
	return symbols, postings, nil
}

func mimirSymbolOffsets(wire mimirWire, section *indexCursor, count uint32, budget int64) ([]int64, error) {
	restarts := (int64(count) + symbolStride - 1) / symbolStride
	if 256+8*restarts > budget {
		return nil, errMimirSparse
	}
	var listedCount uint64
	var countSet bool
	offsets := make([]int64, 0, restarts)
	base := section.pos - 8
	for len(wire) > 0 {
		f, err := wire.next()
		if err != nil {
			return nil, err
		}
		switch {
		case f.number == 1 && f.data != nil:
			for packed := f.data; len(packed) > 0; {
				value, n := binary.Uvarint(packed)
				if n <= 0 || int64(len(offsets)) == restarts || value < 8 ||
					value >= uint64(section.end-base) {
					return nil, errMimirSparse
				}
				offset := base + int64(value)
				if len(offsets) == 0 && value != 8 || len(offsets) > 0 && offset <= offsets[len(offsets)-1] {
					return nil, errMimirSparse
				}
				offsets = append(offsets, offset)
				packed = packed[n:]
			}
		case f.number == 2 && f.data == nil && !countSet:
			countSet, listedCount = true, f.value
		default:
			return nil, errMimirSparse
		}
	}
	if listedCount != uint64(count) || int64(len(offsets)) != restarts {
		return nil, fmt.Errorf("%w: symbol count or restart count differs", errMimirSparse)
	}
	return offsets, nil
}

type mimirPostingGroup struct {
	name        string
	first, last postingAnchor
	middle      postingAnchor
}

func mimirSampling(wire mimirWire) (int, error) {
	var rate uint64
	for len(wire) > 0 {
		f, err := wire.next()
		if err != nil {
			return 0, err
		}
		switch {
		case f.number == 1 && f.data != nil:
		case f.number == 2 && f.data == nil && rate == 0:
			rate = f.value
		default:
			return 0, errMimirSparse
		}
	}
	if rate == 0 || rate > postingStride || postingStride%rate != 0 {
		return 0, fmt.Errorf("%w: incompatible postings sampling %d", errMimirSparse, rate)
	}
	return int(rate), nil
}

func mimirLabel(wire mimirWire) (string, mimirWire, error) {
	var key []byte
	var values mimirWire
	for len(wire) > 0 {
		f, err := wire.next()
		if err != nil {
			return "", nil, err
		}
		switch {
		case f.number == 1 && f.data != nil && key == nil && len(f.data) <= maxIndexString:
			key = f.data
		case f.number == 2 && f.data != nil && values == nil:
			values = f.data
		default:
			return "", nil, errMimirSparse
		}
	}
	if values == nil {
		return "", nil, errMimirSparse
	}
	return string(key), values, nil
}

func mimirAnchor(wire mimirWire, table *indexCursor) (postingAnchor, error) {
	var value []byte
	var offset uint64
	for len(wire) > 0 {
		f, err := wire.next()
		if err != nil {
			return postingAnchor{}, err
		}
		switch {
		case f.number == 1 && f.data != nil && value == nil && len(f.data) <= maxIndexString:
			value = f.data
		case f.number == 2 && f.data == nil && offset == 0 && f.value >= 8:
			offset = f.value
		default:
			return postingAnchor{}, errMimirSparse
		}
	}
	base := table.pos - 8
	if offset < 8 || offset >= uint64(table.end-base) {
		return postingAnchor{}, errMimirSparse
	}
	return postingAnchor{Value: string(value), Table: base + int64(offset)}, nil
}

func mimirPostings(h *sparseHeader, wire mimirWire, table *indexCursor, count uint32, used, budget int64) ([]mimirPostingGroup, error) {
	rate, err := mimirSampling(wire)
	if err != nil {
		return nil, err
	}
	stride := postingStride / rate
	var groups []mimirPostingGroup
	var minCount, maxCount int64
	for len(wire) > 0 {
		f, err := wire.next()
		if err != nil {
			return nil, err
		}
		if f.number == 2 {
			continue
		}
		name, values, err := mimirLabel(f.data)
		if err != nil {
			return nil, err
		}
		if _, ok := h.Postings[name]; ok {
			return nil, errMimirSparse
		}
		used += 256 + int64(len(name))
		if used > budget {
			return nil, errMimirSparse
		}
		group := mimirPostingGroup{name: name}
		var keep []postingAnchor
		var n int
		var endOfPostings uint64
		for len(values) > 0 {
			f, err := values.next()
			if err != nil {
				return nil, err
			}
			if f.number == 2 && f.data == nil && endOfPostings == 0 &&
				f.value >= uint64(h.PostingsStart) && f.value < uint64(h.PostingsEnd) {
				endOfPostings = f.value
				continue
			}
			if f.number != 1 || f.data == nil {
				return nil, errMimirSparse
			}
			a, err := mimirAnchor(f.data, table)
			if err != nil {
				return nil, err
			}
			if n == 0 {
				group.first = a
			} else if a.Table <= group.last.Table || a.Value <= group.last.Value {
				return nil, errMimirSparse
			}
			group.last = a
			if group.middle.Table == 0 && a.Table >= table.pos+(table.end-table.pos)/2 {
				group.middle = a
			}
			if n%stride == 0 {
				oldCap := cap(keep)
				keep = append(keep, a)
				used += int64(cap(keep)-oldCap)*32 + int64(len(a.Value))
				if used > budget {
					return nil, errMimirSparse
				}
			}
			n++
		}
		if n == 0 || endOfPostings == 0 {
			return nil, errMimirSparse
		}
		if n == 1 {
			minCount++
			maxCount++
		} else {
			minCount += int64(n-2)*int64(rate) + 2
			maxCount += int64(n-1)*int64(rate) + 1
		}
		h.Postings[name] = keep
		groups = append(groups, group)
	}
	if int64(count) < minCount || int64(count) > maxCount || len(groups) == 0 {
		return nil, fmt.Errorf("%w: postings count differs", errMimirSparse)
	}
	slices.SortFunc(groups, func(a, b mimirPostingGroup) int { return strings.Compare(a.name, b.name) })
	if groups[0].name != "" || groups[0].first.Value != "" || groups[0].first.Table != table.pos {
		return nil, errMimirSparse
	}
	for i := 1; i < len(groups); i++ {
		if groups[i].first.Table <= groups[i-1].last.Table {
			return nil, errMimirSparse
		}
	}
	return groups, nil
}

func convertMimirSparseHeader(ctx context.Context, o *remoteObject, compressed []byte, budget int64) (*sparseHeader, error) {
	source := bytes.NewReader(compressed)
	gz, err := gzip.NewReader(source)
	if err != nil {
		return nil, err
	}
	defer gz.Close()
	gz.Multistream(false)
	raw, err := io.ReadAll(io.LimitReader(gz, maxMimirSparseDecoded+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxMimirSparseDecoded || source.Len() != 0 {
		return nil, errMimirSparse
	}
	symbols, postings, err := mimirHeaderFields(raw)
	if err != nil {
		return nil, err
	}
	toc, err := readIndexTOC(ctx, o)
	if err != nil {
		return nil, err
	}
	sym, count, err := indexSection(ctx, o, int64(toc.Symbols), int64(toc.Series))
	if err != nil {
		return nil, err
	}
	table, entries, err := indexSection(ctx, o, int64(toc.PostingsTable), o.size-indexTOCSize)
	if err != nil {
		return nil, err
	}
	h := newSparseHeader(toc, sym, count)
	h.TableEnd = table.end
	h.SymbolOffsets, err = mimirSymbolOffsets(symbols, sym, count, budget)
	if err != nil {
		return nil, err
	}
	groups, err := mimirPostings(h, postings, table, entries, 256+int64(len(h.SymbolOffsets))*8, budget)
	if err != nil {
		return nil, err
	}
	if err := verifyMimirSamples(ctx, o, h, groups); err != nil {
		return nil, err
	}
	return h, nil
}

// These probes check the layout against the ETag-pinned TSDB object. The
// Mimir artifact contains no index digest. The probes check compatibility
// with an immutable block and do not authenticate a replacement artifact.
func verifyMimirSamples(ctx context.Context, o *remoteObject, h *sparseHeader, groups []mimirPostingGroup) error {
	if n := len(h.SymbolOffsets); n > 0 {
		for _, i := range sparseSampleIndices(n) {
			start := h.SymbolOffsets[i]
			end := h.SymbolEnd
			if i+1 < n {
				end = h.SymbolOffsets[i+1]
			}
			c := indexCursor{ctx: ctx, object: o, pos: start, end: min(end, start+sparseProbeBytes)}
			var prev []byte
			for range min(symbolStride, int(h.SymbolCount)-i*symbolStride) {
				symbol, err := c.str()
				if err != nil {
					return fmt.Errorf("%w: symbol probe: %w", errMimirSparse, err)
				}
				if prev != nil && bytes.Compare(prev, symbol) >= 0 {
					return fmt.Errorf("%w: unsorted symbol probe", errMimirSparse)
				}
				prev = append(prev[:0], symbol...)
			}
			if c.pos != end {
				return fmt.Errorf("%w: symbol restart mismatch", errMimirSparse)
			}
		}
	}
	for _, i := range sparseSampleIndices(len(groups)) {
		g := groups[i]
		if _, err := verifyMimirPosting(ctx, o, h, g.name, g.first); err != nil {
			return err
		}
		if i+1 < len(groups) {
			end, err := verifyMimirPosting(ctx, o, h, g.name, g.last)
			if err != nil {
				return err
			}
			if end != groups[i+1].first.Table {
				return fmt.Errorf("%w: postings label boundary mismatch", errMimirSparse)
			}
		}
	}
	last := groups[len(groups)-1]
	end, err := verifyMimirPosting(ctx, o, h, last.name, last.last)
	if err != nil {
		return err
	}
	if end != h.TableEnd {
		return fmt.Errorf("%w: postings table end mismatch", errMimirSparse)
	}
	for _, group := range groups {
		if group.middle.Table != 0 {
			_, err := verifyMimirPosting(ctx, o, h, group.name, group.middle)
			return err
		}
	}
	return nil
}

func sparseSampleIndices(n int) []int {
	return slices.Compact([]int{0, n / 4, n / 2, n - 1 - n/4, n - 1})
}

func verifyMimirPosting(ctx context.Context, o *remoteObject, h *sparseHeader, label string, a postingAnchor) (int64, error) {
	c := indexCursor{ctx: ctx, object: o, pos: a.Table, end: min(h.TableEnd, a.Table+sparseProbeBytes)}
	name, value, off, err := c.posting()
	if err != nil {
		return 0, fmt.Errorf("%w: postings probe: %w", errMimirSparse, err)
	}
	if string(name) != label || string(value) != a.Value || off < h.PostingsStart || off > h.PostingsEnd-8 {
		return 0, fmt.Errorf("%w: postings restart mismatch", errMimirSparse)
	}
	return c.pos, nil
}
