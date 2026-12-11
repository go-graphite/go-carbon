package prompart

import (
	"sort"
	"strings"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// The canonical index limits each tuple to MaxNameBytes. Even when all
// labels have empty values, a pair costs at least two length bytes there.
const maxTupleImagePairs = v2part.MaxNameBytes / 2

// A compact pair is six bytes. Each ID can be read using one 32-bit
// load within the pair, including at the end of the image.
func (m *mappedIndex) tupleNameID(pair []byte) uint32 {
	id := imageOrder.Uint32(pair)
	if m.tupleIDBytes == 3 {
		return id & 0x00ffffff
	}
	return id
}

func (m *mappedIndex) tupleValueID(pair []byte) uint32 {
	if m.tupleIDBytes == 3 {
		return imageOrder.Uint32(pair[2:]) >> 8
	}
	return imageOrder.Uint32(pair[4:])
}

func (m *mappedIndex) tuple(i int) []byte {
	return sectionRecord(m.tupleEnds, m.tupleIDs, i, ^uint32(0))
}

func (m *mappedIndex) labelValue(tuple []byte, name string) (string, bool) {
	offset := m.labelOffset(tuple, name)
	if offset < len(tuple) && m.symbol(m.tupleNameID(tuple[offset:])) == name {
		return m.symbol(m.tupleValueID(tuple[offset:])), true
	}
	return "", false
}

func (m *mappedIndex) labelOffset(tuple []byte, name string) int {
	return m.tuplePairBytes * sort.Search(len(tuple)/m.tuplePairBytes, func(i int) bool {
		return m.symbol(m.tupleNameID(tuple[i*m.tuplePairBytes:])) >= name
	})
}

func (m *mappedIndex) validateTuple(tuple []byte) (uint64, bool) {
	var count uint64
	end := uint32(len(m.symbolEnds) / 4)
	var previous string
	for ; len(tuple) != 0; tuple = tuple[m.tuplePairBytes:] {
		id, value := m.tupleNameID(tuple), m.tupleValueID(tuple)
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

func (m *mappedIndex) compareTuples(a, b []byte) int {
	for len(a) != 0 && len(b) != 0 {
		x, y := m.tupleNameID(a), m.tupleNameID(b)
		if x != y {
			if order := strings.Compare(m.symbol(x), m.symbol(y)); order != 0 {
				return order
			}
		}
		x, y = m.tupleValueID(a), m.tupleValueID(b)
		if x != y {
			if order := strings.Compare(m.symbol(x), m.symbol(y)); order != 0 {
				return order
			}
		}
		a, b = a[m.tuplePairBytes:], b[m.tuplePairBytes:]
	}
	return len(a) - len(b)
}
