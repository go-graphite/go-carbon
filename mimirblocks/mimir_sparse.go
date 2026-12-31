package mimirblocks

import (
	"bufio"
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
	mimirSparseName      = "sparse-index-header"
	mimirDefaultSampling = 32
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

// A wire message shares a buffered stream with its parent. Decode or skip a
// bytes field before reading the next field of the parent.
type mimirWire struct {
	r   *mimirWireReader
	end int64
}

type mimirWireReader struct {
	*bufio.Reader
	pos int64
}

type mimirField struct {
	number protowire.Number
	typ    protowire.Type
	value  uint64
	data   mimirWire
}

func (w mimirWire) remaining() int64 { return w.end - w.r.pos }

func (w mimirWire) uvarint() (uint64, error) {
	b, err := w.r.Peek(int(min(w.remaining(), binary.MaxVarintLen64)))
	value, n := binary.Uvarint(b)
	if n > 0 {
		_, _ = w.r.Discard(n)
		w.r.pos += int64(n)
		return value, nil
	}
	if n < 0 || len(b) == binary.MaxVarintLen64 {
		return 0, errors.New("protobuf varint overflows uint64")
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return 0, err
	}
	return 0, io.ErrUnexpectedEOF
}

func (w mimirWire) next() (mimirField, error) {
	tag, err := w.uvarint()
	if err != nil {
		return mimirField{}, fmt.Errorf("%w: protobuf tag at %d: %w", errMimirSparse, w.r.pos, err)
	}
	number, typ := protowire.DecodeTag(tag)
	if !number.IsValid() {
		return mimirField{}, fmt.Errorf("%w: protobuf field number in tag %d", errMimirSparse, tag)
	}
	switch typ {
	case protowire.VarintType, protowire.BytesType:
	default:
		return mimirField{}, fmt.Errorf("%w: protobuf field %d has wire type %d", errMimirSparse, number, typ)
	}
	n, err := w.uvarint()
	if err != nil {
		return mimirField{}, fmt.Errorf("%w: protobuf field %d (wire type %d): %w", errMimirSparse, number, typ, err)
	}
	f := mimirField{number: number, typ: typ, value: n}
	if typ == protowire.BytesType {
		if n > uint64(w.remaining()) {
			return mimirField{}, fmt.Errorf("%w: protobuf field %d length %d exceeds remaining %d", errMimirSparse, number, n, w.remaining())
		}
		f.data = mimirWire{r: w.r, end: w.r.pos + int64(n)}
	}
	return f, nil
}

func (w mimirWire) skip() error {
	n, err := io.CopyN(io.Discard, w.r.Reader, w.remaining())
	w.r.pos += n
	if err != nil {
		return fmt.Errorf("%w: skipping protobuf field at %d: %w", errMimirSparse, w.r.pos, err)
	}
	return nil
}

func (w mimirWire) text() (string, error) {
	n := w.remaining()
	if n > maxIndexString {
		return "", fmt.Errorf("%w: string length %d exceeds index limit %d", errMimirSparse, n, maxIndexString)
	}
	if n <= int64(w.r.Size()) {
		b, err := w.r.Peek(int(n))
		if err != nil {
			return "", fmt.Errorf("%w: protobuf string: %w", errMimirSparse, err)
		}
		s := string(b)
		_, _ = w.r.Discard(int(n))
		w.r.pos += n
		return s, nil
	}
	b := make([]byte, int(n))
	if _, err := io.ReadFull(w.r.Reader, b); err != nil {
		return "", fmt.Errorf("%w: protobuf string: %w", errMimirSparse, err)
	}
	w.r.pos += n
	return string(b), nil
}

func mimirHeaderFields(source *bytes.Reader, gz *gzip.Reader, buffered *bufio.Reader, limit int64, visit func(mimirField) error) error {
	gz.Multistream(false)
	buffered.Reset(gz)
	r := mimirWireReader{Reader: buffered}
	wire := mimirWire{r: &r, end: limit}
	var seen [3]bool
	for {
		if _, err := buffered.Peek(1); err != nil {
			if err != io.EOF {
				return fmt.Errorf("%w: gzip payload: %w", errMimirSparse, err)
			}
			break
		}
		f, err := wire.next()
		if err != nil {
			return err
		}
		if f.number > 2 || f.typ != protowire.BytesType || seen[f.number] {
			return fmt.Errorf("%w: unexpected header field %d (wire type %d)", errMimirSparse, f.number, f.typ)
		}
		seen[f.number] = true
		if err := visit(f); err != nil {
			return err
		}
	}
	if !seen[1] || !seen[2] {
		return fmt.Errorf("%w: missing header sections (symbols=%t, postings=%t)", errMimirSparse, seen[1], seen[2])
	}
	if source.Len() != 0 {
		return fmt.Errorf("%w: %d trailing compressed bytes", errMimirSparse, source.Len())
	}
	return nil
}

func mimirSymbolOffsets(wire mimirWire, section *indexCursor, count uint32, restarts int64) ([]int64, error) {
	var listedCount uint64
	var countSet bool
	offsets := make([]int64, 0, restarts)
	base := section.pos - 8
	for wire.remaining() > 0 {
		f, err := wire.next()
		if err != nil {
			return nil, err
		}
		switch {
		case f.number == 1 && f.typ == protowire.BytesType:
			for f.data.remaining() > 0 {
				value, err := f.data.uvarint()
				if err != nil || int64(len(offsets)) == restarts || value < 8 ||
					value >= uint64(section.end-base) {
					return nil, fmt.Errorf("%w: symbol restart %d offset %d (want %d restarts, section length %d, varint error %s)", errMimirSparse, len(offsets), value, restarts, section.end-base, fmt.Sprint(err))
				}
				offset := base + int64(value)
				if len(offsets) == 0 && value != 8 || len(offsets) > 0 && offset <= offsets[len(offsets)-1] {
					return nil, fmt.Errorf("%w: symbol restart %d out of order at offset %d", errMimirSparse, len(offsets), value)
				}
				offsets = append(offsets, offset)
			}
		case f.number == 2 && f.typ == protowire.VarintType && !countSet:
			countSet, listedCount = true, f.value
		default:
			return nil, fmt.Errorf("%w: unexpected symbols field %d (wire type %d)", errMimirSparse, f.number, f.typ)
		}
	}
	if listedCount != uint64(count) || int64(len(offsets)) != restarts {
		return nil, fmt.Errorf("%w: symbols count %d (want %d), restarts %d (want %d)", errMimirSparse, listedCount, count, len(offsets), restarts)
	}
	return offsets, nil
}

type mimirPostingGroup struct {
	name           string
	first, last    postingAnchor
	middle         postingAnchor
	previousSample int64
}

func mimirSampling(wire mimirWire) (int, error) {
	var rate uint64
	for wire.remaining() > 0 {
		f, err := wire.next()
		if err != nil {
			return 0, err
		}
		switch {
		case f.number == 1 && f.typ == protowire.BytesType:
			if err := f.data.skip(); err != nil {
				return 0, err
			}
		case f.number == 2 && f.typ == protowire.VarintType && rate == 0:
			if f.value == 0 {
				return 0, fmt.Errorf("%w: incompatible postings sampling 0", errMimirSparse)
			}
			rate = f.value
		default:
			return 0, fmt.Errorf("%w: unexpected postings field %d (wire type %d)", errMimirSparse, f.number, f.typ)
		}
	}
	if rate == 0 || rate > postingStride || postingStride%rate != 0 {
		return 0, fmt.Errorf("%w: incompatible postings sampling %d", errMimirSparse, rate)
	}
	return int(rate), nil
}

func mimirAnchor(wire mimirWire, table *indexCursor) (postingAnchor, error) {
	var a postingAnchor
	var valueSet bool
	var offset uint64
	for wire.remaining() > 0 {
		f, err := wire.next()
		if err != nil {
			return postingAnchor{}, err
		}
		switch {
		case f.number == 1 && f.typ == protowire.BytesType && !valueSet:
			a.Value, err = f.data.text()
			if err != nil {
				return postingAnchor{}, err
			}
			valueSet = true
		case f.number == 2 && f.typ == protowire.VarintType && offset == 0 && f.value >= 8:
			offset = f.value
		default:
			return postingAnchor{}, fmt.Errorf("%w: unexpected anchor field %d (wire type %d, value %d)", errMimirSparse, f.number, f.typ, f.value)
		}
	}
	base := table.pos - 8
	if offset < 8 || offset >= uint64(table.end-base) {
		return postingAnchor{}, fmt.Errorf("%w: postings table offset %d outside [8,%d)", errMimirSparse, offset, table.end-base)
	}
	a.Table = base + int64(offset)
	return a, nil
}

func mimirLabel(wire mimirWire, h *sparseHeader, table *indexCursor, stride int, used *int64, budget int64) (group mimirPostingGroup, keep []postingAnchor, n int, err error) {
	var nameSet, valuesSet bool
	for wire.remaining() > 0 {
		f, err := wire.next()
		if err != nil {
			return group, nil, 0, err
		}
		switch {
		case f.number == 1 && f.typ == protowire.BytesType && !nameSet:
			group.name, err = f.data.text()
			if err != nil {
				return group, nil, 0, err
			}
			nameSet = true
		case f.number == 2 && f.typ == protowire.BytesType && !valuesSet:
			keep, n, err = mimirLabelValues(&group, f.data, h, table, stride, used, budget)
			if err != nil {
				return group, nil, 0, err
			}
			valuesSet = true
		default:
			return group, nil, 0, fmt.Errorf("%w: unexpected label field %d (wire type %d, value %d)", errMimirSparse, f.number, f.typ, f.value)
		}
	}
	if !valuesSet {
		return group, nil, 0, fmt.Errorf("%w: missing postings values for label %.128q", errMimirSparse, group.name)
	}
	return group, keep, n, nil
}

func mimirLabelValues(group *mimirPostingGroup, wire mimirWire, h *sparseHeader, table *indexCursor, stride int, used *int64, budget int64) ([]postingAnchor, int, error) {
	var keep []postingAnchor
	var n int
	var endOfPostings uint64
	var previous int64
	for wire.remaining() > 0 {
		f, err := wire.next()
		if err != nil {
			return nil, 0, err
		}
		if f.number == 2 && f.typ == protowire.VarintType && endOfPostings == 0 &&
			f.value >= uint64(h.PostingsStart) && f.value < uint64(h.PostingsEnd) {
			endOfPostings = f.value
			continue
		}
		if f.number != 1 || f.typ != protowire.BytesType {
			return nil, 0, fmt.Errorf("%w: unexpected values field %d (wire type %d, value %d) for label %.128q (last-value offset %d, postings [%d,%d))", errMimirSparse, f.number, f.typ, f.value, group.name, endOfPostings, h.PostingsStart, h.PostingsEnd)
		}
		a, err := mimirAnchor(f.data, table)
		if err != nil {
			return nil, 0, fmt.Errorf("label %.128q anchor %d: %w", group.name, n, err)
		}
		if n == 0 {
			group.first = a
		} else if a.Table <= group.last.Table || a.Value <= group.last.Value {
			return nil, 0, fmt.Errorf("%w: postings anchors out of order for label %.128q: %.128q at %d after %.128q at %d", errMimirSparse, group.name, a.Value, a.Table, group.last.Value, group.last.Table)
		}
		previous, group.last = group.last.Table, a
		if group.middle.Table == 0 && a.Table >= table.pos+(table.end-table.pos)/2 {
			group.middle = a
		}
		if n%stride == 0 {
			oldCap := cap(keep)
			keep = append(keep, a)
			*used += int64(cap(keep)-oldCap)*32 + int64(len(a.Value))
			if *used > budget {
				return nil, 0, fmt.Errorf("%w: anchors for label %.128q need %d bytes, budget %d", errSparseHeaderMemoryBudget, group.name, *used, budget)
			}
		}
		n++
	}
	if n == 0 || endOfPostings == 0 {
		return nil, 0, fmt.Errorf("%w: label %.128q has %d anchors and last-value offset %d", errMimirSparse, group.name, n, endOfPostings)
	}
	if n > 1 && (n-1)%stride == 0 {
		group.previousSample = previous
	}
	return keep, n, nil
}

func mimirPostings(h *sparseHeader, wire mimirWire, table *indexCursor, count uint32, rate int, used, budget int64) ([]mimirPostingGroup, error) {
	stride := postingStride / rate
	var groups []mimirPostingGroup
	var minCount, maxCount int64
	var rateSeen bool
	for wire.remaining() > 0 {
		f, err := wire.next()
		if err != nil {
			return nil, err
		}
		switch {
		case f.number == 2 && f.typ == protowire.VarintType && !rateSeen:
			if f.value != uint64(rate) {
				return nil, fmt.Errorf("%w: postings sampling %d, expected %d", errMimirSparse, f.value, rate)
			}
			rateSeen = true
			continue
		case f.number != 1 || f.typ != protowire.BytesType:
			return nil, fmt.Errorf("%w: unexpected postings field %d (wire type %d)", errMimirSparse, f.number, f.typ)
		}
		group, keep, n, err := mimirLabel(f.data, h, table, stride, &used, budget)
		if err != nil {
			return nil, err
		}
		if _, ok := h.Postings[group.name]; ok {
			return nil, fmt.Errorf("%w: duplicate postings label %.128q", errMimirSparse, group.name)
		}
		used += 256 + int64(len(group.name))
		if used > budget {
			return nil, fmt.Errorf("%w: label %.128q needs %d bytes, budget %d", errSparseHeaderMemoryBudget, group.name, used, budget)
		}
		if n == 1 {
			minCount++
			maxCount++
		} else {
			minCount += int64(n-2)*int64(rate) + 2
			maxCount += int64(n-1)*int64(rate) + 1
		}
		h.Postings[group.name] = keep
		groups = append(groups, group)
	}
	if !rateSeen {
		return nil, fmt.Errorf("%w: missing postings sampling", errMimirSparse)
	}
	if int64(count) < minCount || int64(count) > maxCount || len(groups) == 0 {
		return nil, fmt.Errorf("%w: postings count %d outside [%d,%d] (%d label groups, sampling %d)", errMimirSparse, count, minCount, maxCount, len(groups), rate)
	}
	slices.SortFunc(groups, func(a, b mimirPostingGroup) int { return strings.Compare(a.name, b.name) })
	if groups[0].name != "" || groups[0].first.Value != "" || groups[0].first.Table != table.pos {
		return nil, fmt.Errorf("%w: invalid all-postings anchor: label %.128q, value %.128q, offset %d, want offset %d", errMimirSparse, groups[0].name, groups[0].first.Value, groups[0].first.Table, table.pos)
	}
	for i := 1; i < len(groups); i++ {
		if groups[i].first.Table <= groups[i-1].last.Table {
			return nil, fmt.Errorf("%w: postings label %.128q starts at %d after label %.128q ends at %d", errMimirSparse, groups[i].name, groups[i].first.Table, groups[i-1].name, groups[i-1].last.Table)
		}
	}
	return groups, nil
}

func convertMimirSparseHeader(ctx context.Context, o *remoteObject, compressed []byte, budget int64) (*sparseHeader, error) {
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
	// Every Mimir sample comes from an index entry. Its strings fit in the
	// table's byte length. Allow up to ten bytes per varint for the rest
	// of each anchor and label group, and for each symbol restart.
	restarts := (int64(count) + symbolStride - 1) / symbolStride
	symbolBytes := 256 + 8*restarts
	if symbolBytes > budget {
		return nil, fmt.Errorf("%w: symbols need %d bytes, budget %d", errSparseHeaderMemoryBudget, symbolBytes, budget)
	}
	limit := 64 + 10*restarts + (table.end - table.pos) + 80*int64(entries)
	source := bytes.NewReader(compressed)
	gz, err := gzip.NewReader(source)
	if err != nil {
		return nil, fmt.Errorf("%w: gzip header: %w", errMimirSparse, err)
	}
	defer gz.Close()
	buffered := bufio.NewReaderSize(gz, 64<<10)

	reset := func() error {
		source.Reset(compressed)
		if err := gz.Reset(source); err != nil {
			return fmt.Errorf("%w: gzip reset: %w", errMimirSparse, err)
		}
		return nil
	}
	decode := func(rate int) (*sparseHeader, []mimirPostingGroup, error) {
		h := newSparseHeader(toc, sym, count)
		h.TableEnd = table.end
		var groups []mimirPostingGroup
		err := mimirHeaderFields(source, gz, buffered, limit, func(f mimirField) error {
			var err error
			if f.number == 1 {
				h.SymbolOffsets, err = mimirSymbolOffsets(f.data, sym, count, restarts)
			} else {
				groups, err = mimirPostings(h, f.data, table, entries, rate, symbolBytes, budget)
			}
			return err
		})
		if err != nil {
			return nil, nil, err
		}
		return h, groups, nil
	}

	// Mimir writes the rate after the postings groups. Try its default rate
	// and verify it on the same pass, keeping only the anchors we will use.
	rate := mimirDefaultSampling
	h, groups, err := decode(rate)
	if err != nil {
		decodeErr := err
		if err := reset(); err != nil {
			return nil, err
		}
		// Sidecars with other sampling rates need the rate before decoding.
		// Skip the groups without retaining them or expanding the budget.
		err = mimirHeaderFields(source, gz, buffered, limit, func(f mimirField) error {
			if f.number == 1 {
				return f.data.skip()
			}
			var err error
			rate, err = mimirSampling(f.data)
			return err
		})
		if err != nil {
			return nil, err
		}
		if rate == mimirDefaultSampling {
			return nil, decodeErr
		}
		if err := reset(); err != nil {
			return nil, err
		}
		h, groups, err = decode(rate)
		if err != nil {
			return nil, err
		}
	}
	if err := normalizeMimirLastAnchors(ctx, o, h, groups, rate); err != nil {
		return nil, err
	}
	if err := verifyMimirSamples(ctx, o, h, groups); err != nil {
		return nil, err
	}
	return h, nil
}

// Mimir always includes the final value. When that sample lands at a
// retained ordinal it may still be early. Check only the preceding native
// stride so that the retained offsets match those built by the index scan.
func normalizeMimirLastAnchors(ctx context.Context, o *remoteObject, h *sparseHeader, groups []mimirPostingGroup, rate int) error {
	for _, group := range groups {
		if group.previousSample == 0 {
			continue
		}
		c := indexCursor{ctx: ctx, object: o, pos: group.previousSample, end: group.last.Table}
		steps := 0
		for c.pos < c.end && steps < rate {
			name, _, _, err := c.posting()
			if err != nil || string(name) != group.name {
				return fmt.Errorf("%w: invalid final postings stride for label %.128q at %d before %d (index label %.128q, error %s)", errMimirSparse, group.name, c.pos, c.end, name, fmt.Sprint(err))
			}
			steps++
		}
		if c.pos != c.end {
			return fmt.Errorf("%w: final postings stride for label %.128q ends at %d, want %d (sampling %d)", errMimirSparse, group.name, c.pos, c.end, rate)
		}
		if steps < rate {
			anchors := h.Postings[group.name]
			anchors[len(anchors)-1] = postingAnchor{}
			h.Postings[group.name] = anchors[:len(anchors)-1]
		}
	}
	return nil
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
			c := indexCursor{ctx: ctx, object: o, pos: start, end: end}
			var prev []byte
			for range min(symbolStride, int(h.SymbolCount)-i*symbolStride) {
				symbol, err := c.str()
				if err != nil {
					return fmt.Errorf("%w: symbol probe: %w", errMimirSparse, err)
				}
				if prev != nil && bytes.Compare(prev, symbol) >= 0 {
					return fmt.Errorf("%w: unsorted symbol probe at restart %d (offset %d)", errMimirSparse, i, start)
				}
				prev = append(prev[:0], symbol...)
			}
			if c.pos != end {
				return fmt.Errorf("%w: symbol restart %d from %d ends at %d, want %d", errMimirSparse, i, start, c.pos, end)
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
				return fmt.Errorf("%w: postings label %.128q ends at %d, next label %.128q starts at %d", errMimirSparse, g.name, end, groups[i+1].name, groups[i+1].first.Table)
			}
		}
	}
	last := groups[len(groups)-1]
	end, err := verifyMimirPosting(ctx, o, h, last.name, last.last)
	if err != nil {
		return err
	}
	if end != h.TableEnd {
		return fmt.Errorf("%w: postings table ends at %d, want %d", errMimirSparse, end, h.TableEnd)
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
	c := indexCursor{ctx: ctx, object: o, pos: a.Table, end: h.TableEnd}
	name, value, off, err := c.posting()
	if err != nil {
		return 0, fmt.Errorf("%w: postings probe: %w", errMimirSparse, err)
	}
	if string(name) != label || string(value) != a.Value || off < h.PostingsStart || off > h.PostingsEnd-8 {
		return 0, fmt.Errorf("%w: postings restart at %d: index has %.128q=%.128q (list offset %d), header has %.128q=%.128q (list range [%d,%d])", errMimirSparse, a.Table, name, value, off, label, a.Value, h.PostingsStart, h.PostingsEnd-8)
	}
	return c.pos, nil
}
