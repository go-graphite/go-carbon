package prompart

import (
	"context"
	"strings"
	"unicode/utf8"
	"unsafe"

	"github.com/prometheus/prometheus/model/labels"
)

func sectionRecord(ends, data []byte, i int, mask uint32) []byte {
	var start uint32
	if i > 0 {
		start = imageOrder.Uint32(ends[(i-1)*4:]) & mask
	}
	end := imageOrder.Uint32(ends[i*4:]) & mask
	return data[start:end]
}

// Only use borrowed strings while the snapshot is pinned. Labels and label
// discovery values copied to the caller must outlive the snapshot.
func (m *mappedIndex) symbol(id uint32) string {
	b := sectionRecord(m.symbolEnds, m.symbols, int(id), ^uint32(0))
	return unsafe.String(unsafe.SliceData(b), len(b))
}

func (m *mappedIndex) validateSymbols(ctx context.Context) error {
	var previous uint32
	for i := 0; i < len(m.symbolEnds); i += 4 {
		if i%(4096*4) == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		end := imageOrder.Uint32(m.symbolEnds[i:])
		if end < previous || uint64(end) > uint64(len(m.symbols)) || !utf8.Valid(m.symbols[previous:end]) {
			return errIndexImage
		}
		previous = end
	}
	if uint64(previous) != uint64(len(m.symbols)) {
		return errIndexImage
	}
	return nil
}

func (m *mappedIndex) labelsAt(row int, builder *labels.ScratchBuilder) labels.Labels {
	if m.rowLabels == nil {
		return m.materializeLabels(row, builder)
	}
	slot := &m.rowLabels[(row^(row>>6))%len(m.rowLabels)]
	entry := slot.labels.Load()
	if entry != nil && entry.row == row {
		return entry.labels
	}
	result := m.materializeLabels(row, builder)
	// Admit a repeated row without displacing a hot entry on a single scan.
	id := uint32(row) + 1
	if slot.recent.Load() == id && result.ByteSize() <= mappedLabelRowMax {
		slot.labels.CompareAndSwap(entry, &mappedLabelRow{row: row, labels: result})
	} else {
		slot.recent.Store(id)
	}
	return result
}

func (m *mappedIndex) materializeLabels(row int, builder *labels.ScratchBuilder) labels.Labels {
	return handoffLabels(builder, func(builder *labels.ScratchBuilder) {
		for b := m.tuple(row); len(b) != 0; b = b[m.tuplePairBytes:] {
			builder.Add(m.symbol(m.tupleNameID(b)), m.symbol(m.tupleValueID(b)))
		}
	})
}

func (m *mappedIndex) matches(row int, matchers []*labels.Matcher) bool {
	tuple := m.tuple(row)
	for _, matcher := range matchers {
		value, _ := m.labelValue(tuple, matcher.Name)
		if !matcher.Matches(value) {
			return false
		}
	}
	return true
}

type mappedLabelPosition struct {
	end    int
	nameID uint32
}

func (m *mappedIndex) rowMatcher(matchers []*labels.Matcher) func(int) bool {
	positions := make([]mappedLabelPosition, len(matchers))
	return func(row int) bool {
		tuple := m.tuple(row)
		for i, matcher := range matchers {
			if !matcher.Matches(m.rowLabelValue(tuple, matcher.Name, &positions[i])) {
				return false
			}
		}
		return true
	}
}

func (m *mappedIndex) rowLabelValue(tuple []byte, name string, pos *mappedLabelPosition) string {
	// Consecutive rows often share a label schema. The name ID verifies the
	// hint before we use the tuple position.
	if pos.end != 0 && pos.end <= len(tuple) {
		pair := tuple[pos.end-m.tuplePairBytes : pos.end]
		if m.tupleNameID(pair) == pos.nameID {
			return m.symbol(m.tupleValueID(pair))
		}
	}
	offset := m.labelOffset(tuple, name)
	if offset == len(tuple) {
		return ""
	}
	nameID := m.tupleNameID(tuple[offset:])
	if m.symbol(nameID) != name {
		return ""
	}
	*pos = mappedLabelPosition{end: offset + m.tuplePairBytes, nameID: nameID}
	return m.symbol(m.tupleValueID(tuple[offset:]))
}

func (m *mappedIndex) collectLabels(row int, name string, values map[string]struct{}) {
	tuple := m.tuple(row)
	if name != "" {
		if value, ok := m.labelValue(tuple, name); ok {
			copyMappedLabel(value, values)
		}
		return
	}
	for len(tuple) != 0 {
		copyMappedLabel(m.symbol(m.tupleNameID(tuple)), values)
		tuple = tuple[m.tuplePairBytes:]
	}
}

func copyMappedLabel(value string, out map[string]struct{}) {
	if _, ok := out[value]; !ok {
		out[strings.Clone(value)] = struct{}{}
	}
}
