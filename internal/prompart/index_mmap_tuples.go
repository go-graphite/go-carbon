package prompart

import (
	"math"
	"sort"
	"strings"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
)

// The canonical index limits each tuple to MaxNameBytes. Even when all
// labels have empty values, a pair costs at least two length bytes there.
const maxTupleImagePairs = v2part.MaxNameBytes / 2

type imageTuple struct {
	data, columns   []byte
	count, startBit int
	idBytes         int
}

func (t imageTuple) packedID(i int) uint32 {
	col := t.columns[i*imageTupleColumnSize:]
	base := imageOrder.Uint32(col)
	width := col[6]
	if width == 0 {
		return base
	}
	bit := t.startBit + int(imageOrder.Uint16(col[4:]))
	delta := imageOrder.Uint64(t.data[bit/8:]) >> (bit % 8) & (1<<width - 1)
	return base + uint32(delta)
}

// A dense pair uses six or eight bytes. The two 24-bit IDs are each
// addressable with a 32-bit load that stays within the pair.
func (t imageTuple) nameID(i int) uint32 {
	if t.columns != nil {
		return t.packedID(2 * i)
	}
	id := imageOrder.Uint32(t.data[i*2*t.idBytes:])
	if t.idBytes == 3 {
		return id & 0x00ffffff
	}
	return id
}

func (t imageTuple) valueID(i int) uint32 {
	if t.columns != nil {
		return t.packedID(2*i + 1)
	}
	if t.idBytes == 3 {
		return imageOrder.Uint32(t.data[i*6+2:]) >> 8
	}
	return imageOrder.Uint32(t.data[i*8+4:])
}

func (m *mappedIndex) tuple(i int) imageTuple {
	if m.groupedTuples {
		return m.groupedTuple(i)
	}
	data := sectionRecord(m.tupleEnds, m.tupleIDs, i, math.MaxUint32)
	return imageTuple{data: data, count: len(data) / (2 * m.tupleIDBytes), idBytes: m.tupleIDBytes}
}

func (m *mappedIndex) labelValue(tuple imageTuple, name string) (string, bool) {
	i := m.labelPosition(tuple, name)
	if i < tuple.count && m.symbol(tuple.nameID(i)) == name {
		return m.symbol(tuple.valueID(i)), true
	}
	return "", false
}

func (m *mappedIndex) labelPosition(tuple imageTuple, name string) int {
	return sort.Search(tuple.count, func(i int) bool {
		return m.symbol(tuple.nameID(i)) >= name
	})
}

func (m *mappedIndex) validateTuple(tuple imageTuple) (uint64, bool) {
	var count uint64
	end := uint32(len(m.symbolEnds) / 4)
	var previous string
	for i := range tuple.count {
		id, value := tuple.nameID(i), tuple.valueID(i)
		if id >= end || value >= end {
			return 0, false
		}
		name := m.symbol(id)
		if name <= previous {
			return 0, false
		}
		if len(m.pairNames) != 0 && name != prom.NameLabel && m.symbol(value) != "" {
			count++
		}
		previous = name
	}
	return count, true
}

func (m *mappedIndex) compareTuples(a, b imageTuple) int {
	for i := range min(a.count, b.count) {
		x, y := a.nameID(i), b.nameID(i)
		if x != y {
			if order := strings.Compare(m.symbol(x), m.symbol(y)); order != 0 {
				return order
			}
		}
		x, y = a.valueID(i), b.valueID(i)
		if x != y {
			if order := strings.Compare(m.symbol(x), m.symbol(y)); order != 0 {
				return order
			}
		}
	}
	return a.count - b.count
}
