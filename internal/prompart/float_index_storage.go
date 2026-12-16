package prompart

import (
	"maps"
	"math"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"unsafe"
)

// A published part owns one mapping. The reader's inventory read lock pins
// the part for Select, probe and worker lanes. Retirement takes the write
// lock before dropping the owner reference. A staged seal owns its parts
// until it installs them or closes them on error.
type floatIndexMapping struct {
	raw  []byte
	once sync.Once
	err  error
}

var mappedFloatIndexBytes atomic.Int64

// MappedFloatIndexBytes reports page-rounded anonymous storage for writable
// Prometheus parts, including parts being staged or loaded on first use.
func MappedFloatIndexBytes() int64 { return mappedFloatIndexBytes.Load() }

func floatIndexPageBytes(n int) int64 {
	page := int64(os.Getpagesize())
	return (int64(n) + page - 1) / page * page
}

func (m *floatIndexMapping) close() error {
	if m == nil {
		return nil
	}
	m.once.Do(func() {
		m.err = unmapFloatIndex(m.raw)
		if m.err == nil {
			mappedFloatIndexBytes.Add(-floatIndexPageBytes(len(m.raw)))
			m.raw = nil
		}
	})
	return m.err
}

// These types contain no Go pointers. Views use native byte order and never
// leave the process. Checkpoints still encode each field in their wire format.
type floatIndexWord interface {
	byte | uint16 | uint32 | run | rowRange | sealedMetric | ownerChunkRow | ownerChunkBounds
}

type floatIndexArena []byte

func floatIndexAlign(n uint64) uint64 { return (n + 7) &^ 7 }

func floatIndexSize[T floatIndexWord](n int) uint64 {
	var word T
	return floatIndexAlign(uint64(n) * uint64(unsafe.Sizeof(word)))
}

func floatIndexTake[T floatIndexWord](a *floatIndexArena, n int) []T {
	if n == 0 {
		return nil
	}
	out := unsafe.Slice((*T)(unsafe.Pointer(unsafe.SliceData(*a))), n)
	*a = (*a)[floatIndexSize[T](n):]
	return out
}

func floatIndexCopy[T floatIndexWord](a *floatIndexArena, src []T) []T {
	out := floatIndexTake[T](a, len(src))
	copy(out, src)
	return out
}

type sealedMetric struct {
	textEnd, rangesEnd uint32
}

type ownerChunkRow struct {
	row, boundsEnd uint32
}

type floatIndexLengths struct {
	symbolBytes, metricBytes, ranges, names, bounds int
}

func (n floatIndexLengths) size(p *sealedPart, q *queryIndex, compact *floatQueryIndex) uint64 {
	size := floatIndexSize[run](len(p.runs))
	if q != nil {
		size += floatIndexSize[uint32](len(q.offsets)) +
			floatIndexSize[uint32](len(q.pairs)) +
			floatIndexSize[uint32](len(q.symbols)) +
			floatIndexSize[byte](n.symbolBytes) +
			floatIndexSize[sealedMetric](len(q.metrics)) +
			floatIndexSize[byte](n.metricBytes) +
			floatIndexSize[rowRange](n.ranges)
	}
	if compact != nil {
		size += floatIndexSize[uint16](len(compact.rowIDs)) +
			floatIndexSize[byte](len(compact.values)) +
			floatIndexSize[uint32](len(compact.layouts)) +
			floatIndexSize[uint32](n.names)
	}
	if p.membership != nil {
		size += floatIndexSize[byte](len(p.membership.short)) +
			floatIndexSize[ownerChunkRow](len(p.membership.chunks)) +
			floatIndexSize[ownerChunkBounds](n.bounds)
	}
	return size
}

func floatIndexParts(index partQueryIndex) (*queryIndex, *floatQueryIndex) {
	switch q := index.(type) {
	case *floatQueryIndex:
		return &q.queryIndex, q
	case *queryIndex:
		return q, nil
	default:
		return nil, nil
	}
}

func (p *sealedPart) mapFloatIndex() bool {
	return p.mapFloatIndexWith(mapFloatIndex)
}

// Build all views before publishing them. On allocation or protection
// failure the existing heap representation remains usable.
func (p *sealedPart) mapFloatIndexWith(allocate func(int) []byte) bool {
	q, compact := floatIndexParts(p.index)
	var lengths floatIndexLengths
	if q != nil {
		for _, symbol := range q.symbols {
			lengths.symbolBytes += len(symbol)
		}
		for metric, ranges := range q.metrics {
			lengths.metricBytes += len(metric)
			lengths.ranges += len(ranges)
		}
	}
	if compact != nil {
		for _, layout := range compact.layouts {
			lengths.names += len(layout)
		}
	}
	if p.membership != nil {
		for _, bounds := range p.membership.chunks {
			lengths.bounds += len(bounds)
		}
	}
	size := lengths.size(p, q, compact)
	// Every packed directory offset fits in uint32. The arena also needs
	// to be addressable by a Go slice on the current architecture.
	if size == 0 || size > min(uint64(math.MaxUint32), uint64(math.MaxInt)) {
		return false
	}
	raw := allocate(int(size))
	if raw == nil {
		return false
	}
	a := floatIndexArena(raw)
	part := *p
	part.runs = floatIndexCopy(&a, p.runs)
	if q != nil {
		mapped := q.mapSections(&a, lengths)
		part.index = &mapped
		if compact != nil {
			packed := compact.mapSections(&a, lengths)
			packed.queryIndex = mapped
			part.index = &packed
		}
	}
	if p.membership != nil {
		part.membership = p.membership.mapSections(&a, lengths.bounds)
	}
	if !protectFloatIndex(raw) {
		_ = unmapFloatIndex(raw)
		return false
	}
	part.floatIndex = &floatIndexMapping{raw: raw}
	mappedFloatIndexBytes.Add(floatIndexPageBytes(len(raw)))
	*p = part
	return true
}

func (q *queryIndex) mapSections(a *floatIndexArena, lengths floatIndexLengths) queryIndex {
	out := queryIndex{
		offsets:    floatIndexCopy(a, q.offsets),
		pairs:      floatIndexCopy(a, q.pairs),
		symbolEnds: floatIndexTake[uint32](a, len(q.symbols)),
		metricRows: floatIndexTake[sealedMetric](a, len(q.metrics)),
	}
	text := floatIndexTake[byte](a, lengths.symbolBytes)
	end := 0
	for i, symbol := range q.symbols {
		end += copy(text[end:], symbol)
		out.symbolEnds[i] = uint32(end)
	}
	out.symbolText = unsafe.String(unsafe.SliceData(text), len(text))

	text = floatIndexTake[byte](a, lengths.metricBytes)
	out.metricRanges = floatIndexTake[rowRange](a, lengths.ranges)
	textEnd, rangesEnd := 0, 0
	for i, name := range slices.Sorted(maps.Keys(q.metrics)) {
		textEnd += copy(text[textEnd:], name)
		rangesEnd += copy(out.metricRanges[rangesEnd:], q.metrics[name])
		out.metricRows[i] = sealedMetric{uint32(textEnd), uint32(rangesEnd)}
	}
	out.metricText = unsafe.String(unsafe.SliceData(text), len(text))
	return out
}

func (q *floatQueryIndex) mapSections(a *floatIndexArena, lengths floatIndexLengths) floatQueryIndex {
	out := floatQueryIndex{
		width:       q.width,
		rowIDs:      floatIndexCopy(a, q.rowIDs),
		values:      floatIndexCopy(a, q.values),
		layoutEnds:  floatIndexTake[uint32](a, len(q.layouts)),
		layoutNames: floatIndexTake[uint32](a, lengths.names),
	}
	end := 0
	for i, layout := range q.layouts {
		end += copy(out.layoutNames[end:], layout)
		out.layoutEnds[i] = uint32(end)
	}
	return out
}

func (m *ownerMembershipIndex) mapSections(a *floatIndexArena, bounds int) *ownerMembershipIndex {
	out := &ownerMembershipIndex{
		short:     floatIndexCopy(a, m.short),
		chunkRows: floatIndexTake[ownerChunkRow](a, len(m.chunks)),
		bounds:    floatIndexTake[ownerChunkBounds](a, bounds),
	}
	end := 0
	for i, row := range slices.Sorted(maps.Keys(m.chunks)) {
		end += copy(out.bounds[end:], m.chunks[row])
		out.chunkRows[i] = ownerChunkRow{uint32(row), uint32(end)}
	}
	return out
}
