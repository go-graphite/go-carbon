package prompart

import (
	"sort"
	"strings"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// The canonical index limits each tuple to MaxNameBytes. Even when all
// labels have empty values, a pair costs at least two length bytes there.
const maxTupleImageBytes = (v2part.MaxNameBytes / 2) * 8

func (m *mappedIndex) tuple(i int) []byte {
	return sectionRecord(m.tupleEnds, m.tupleIDs, i, ^uint32(0))
}

func (m *mappedIndex) labelValue(tuple []byte, name string) (string, bool) {
	offset := m.labelOffset(tuple, name)
	if offset < len(tuple) && m.symbol(imageOrder.Uint32(tuple[offset:])) == name {
		return m.symbol(imageOrder.Uint32(tuple[offset+4:])), true
	}
	return "", false
}

func (m *mappedIndex) labelOffset(tuple []byte, name string) int {
	return 8 * sort.Search(len(tuple)/8, func(i int) bool {
		return m.symbol(imageOrder.Uint32(tuple[i*8:])) >= name
	})
}

func (m *mappedIndex) validateTuple(tuple []byte) (uint64, bool) {
	var count uint64
	end := uint32(len(m.symbolEnds) / 4)
	var previous string
	for ; len(tuple) != 0; tuple = tuple[8:] {
		id, value := imageOrder.Uint32(tuple), imageOrder.Uint32(tuple[4:])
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
		x, y := imageOrder.Uint32(a), imageOrder.Uint32(b)
		if x != y {
			if order := strings.Compare(m.symbol(x), m.symbol(y)); order != 0 {
				return order
			}
		}
		x, y = imageOrder.Uint32(a[4:]), imageOrder.Uint32(b[4:])
		if x != y {
			if order := strings.Compare(m.symbol(x), m.symbol(y)); order != 0 {
				return order
			}
		}
		a, b = a[8:], b[8:]
	}
	return len(a) - len(b)
}
