package prompart

import (
	"encoding/binary"
	"math"
	"sort"

	"github.com/prometheus/prometheus/model/labels"
)

// floatQueryIndex shares the ordered label names of each row layout within a
// writable generation. Common value IDs take two bytes and larger
// dictionaries use three. Oversized indexes retain the dense representation.
type floatQueryIndex struct {
	queryIndex
	layouts [][]uint32
	rowIDs  []uint16
	values  []byte
	width   int

	layoutEnds  []uint32
	layoutNames []uint32
}

func compactFloatIndex(index *queryIndex) partQueryIndex {
	width := 2
	if len(index.symbols) > math.MaxUint16+1 {
		width = 3
	}
	if len(index.symbols) > 1<<24 || len(index.pairs)/2 > math.MaxInt/width {
		return index
	}
	q := &floatQueryIndex{
		queryIndex: *index,
		rowIDs:     make([]uint16, 0, len(index.offsets)-1),
		values:     make([]byte, 0, len(index.pairs)/2*width),
		width:      width,
	}
	layoutIDs := make(map[string]uint16)
	var layout []byte
	var previous []uint32
	var id uint16
	for row := range len(index.offsets) - 1 {
		pairs := index.labelPairs(row)
		sameLayout := len(pairs) == 2*len(previous) && row != 0
		for i := 0; i < len(pairs); i += 2 {
			sameLayout = sameLayout && previous[i/2] == pairs[i]
			value := pairs[i+1]
			q.values = binary.LittleEndian.AppendUint16(q.values, uint16(value))
			if width == 3 {
				q.values = append(q.values, byte(value>>16))
			}
		}
		if !sameLayout {
			layout = layout[:0]
			for i := 0; i < len(pairs); i += 2 {
				layout = binary.LittleEndian.AppendUint32(layout, pairs[i])
			}
			found, ok := layoutIDs[string(layout)]
			if !ok {
				if len(q.layouts) > math.MaxUint16 {
					return index
				}
				found = uint16(len(q.layouts))
				layoutIDs[string(layout)] = found
				names := make([]uint32, len(pairs)/2)
				for i := range names {
					names[i] = pairs[2*i]
				}
				q.layouts = append(q.layouts, names)
			}
			id, previous = found, q.layouts[found]
		}
		q.rowIDs = append(q.rowIDs, id)
	}
	q.pairs = nil
	return q
}

func (q *floatQueryIndex) valueAt(index int) string {
	pos := index * q.width
	id := uint32(binary.LittleEndian.Uint16(q.values[pos:]))
	if q.width == 3 {
		id |= uint32(q.values[pos+2]) << 16
	}
	return q.symbolAt(id)
}

func (q *floatQueryIndex) labelsAt(row int, builder *labels.ScratchBuilder) labels.Labels {
	if q.mappedSymbols() {
		return handoffLabels(builder, func(builder *labels.ScratchBuilder) {
			q.addLabels(row, builder)
		})
	}
	q.buildLabels(row, builder)
	return builder.Labels()
}

func (q *floatQueryIndex) buildLabels(row int, builder *labels.ScratchBuilder) {
	builder.Reset()
	q.addLabels(row, builder)
}

func (q *floatQueryIndex) layoutCount() int { return len(q.layouts) + len(q.layoutEnds) }

func (q *floatQueryIndex) layoutAt(id uint16) []uint32 {
	if q.layoutEnds == nil {
		return q.layouts[id]
	}
	var start uint32
	if id != 0 {
		start = q.layoutEnds[id-1]
	}
	return q.layoutNames[start:q.layoutEnds[id]]
}

func (q *floatQueryIndex) addLabels(row int, builder *labels.ScratchBuilder) {
	names := q.layoutAt(q.rowIDs[row])
	offset := int(q.offsets[row] / 2)
	for i, name := range names {
		builder.Add(q.symbolAt(name), q.valueAt(offset+i))
	}
}

// appendLabelKey writes the same length-delimited label pairs used by query
// accounting. Symbol IDs are local to a seal, so use their exact strings.
func (q *floatQueryIndex) appendLabelKey(row int, dst []byte) []byte {
	names := q.layoutAt(q.rowIDs[row])
	offset := int(q.offsets[row] / 2)
	for i, name := range names {
		dst = appendText(dst, q.symbolAt(name))
		dst = appendText(dst, q.valueAt(offset+i))
	}
	return dst
}

func (q *floatQueryIndex) labelValue(row int, name string) (string, bool) {
	names := q.layoutAt(q.rowIDs[row])
	i := sort.Search(len(names), func(i int) bool { return q.symbolAt(names[i]) >= name })
	if i < len(names) && q.symbolAt(names[i]) == name {
		return q.valueAt(int(q.offsets[row]/2) + i), true
	}
	return "", false
}

func (q *floatQueryIndex) matches(row int, matchers []*labels.Matcher) bool {
	for _, matcher := range matchers {
		value, _ := q.labelValue(row, matcher.Name)
		if !matcher.Matches(value) {
			return false
		}
	}
	return true
}

func (q *floatQueryIndex) collectLabels(row int, name string, values map[string]struct{}) {
	if name != "" {
		if value, ok := q.labelValue(row, name); ok {
			q.collectSymbol(value, values)
		}
		return
	}
	for _, id := range q.layoutAt(q.rowIDs[row]) {
		q.collectSymbol(q.symbolAt(id), values)
	}
}
