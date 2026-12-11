package prompart

import (
	"math/bits"

	"github.com/cespare/xxhash/v2"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
)

const spanFilterBytes = 4 * dataBlockSize

const (
	spanFilterMinValues = 4
	spanFilterMaxValues = 12
	spanFilterMaxPairs  = 80
	spanFilterPrefix    = 8
)

// Each range starts at a complete row. A positive matcher can rule out
// the range without opening its frames when all of its values are absent.
type spanFilter struct {
	// An omitted name disables pruning on labels with many distinct values.
	omitted [16]byte
	pairs   [48]byte
}

type spanLabelValues struct {
	pairs [spanFilterMaxValues]uint64
	count int
}

type spanFilterBuilder map[uint64]spanLabelValues

func (b spanFilterBuilder) add(l labels.Label) {
	if l.Name == prom.NameLabel {
		return
	}
	name := xxhash.Sum64String(l.Name)
	values := b[name]
	if values.count > len(values.pairs) {
		return
	}
	pair := spanFilterHash(name, l.Value)
	for _, known := range values.pairs[:values.count] {
		if known == pair {
			return
		}
	}
	if values.count < len(values.pairs) {
		values.pairs[values.count] = pair
	}
	values.count++
	b[name] = values
}

func (b spanFilterBuilder) flush() spanFilter {
	var f spanFilter
	var names [spanFilterMaxValues + 1]int
	for _, values := range b {
		if values.count <= spanFilterMaxValues {
			names[values.count]++
		}
	}
	// Retain the original low-cardinality terms. Use spare capacity for
	// more selective labels before marking their names as omitted.
	used := 0
	for n := 1; n <= spanFilterMinValues; n++ {
		used += n * names[n]
	}
	maxValues := spanFilterMinValues
	for n := maxValues + 1; n <= spanFilterMaxValues; n++ {
		used += n * names[n]
		if used > spanFilterMaxPairs {
			break
		}
		maxValues = n
	}
	for name, values := range b {
		if values.count > maxValues {
			addSpanFilterBits(f.omitted[:], name)
			continue
		}
		for _, pair := range values.pairs[:values.count] {
			addSpanFilterBits(f.pairs[:], pair)
		}
	}
	clear(b)
	return f
}

func spanFilterHash(name uint64, value string) uint64 {
	return bits.RotateLeft64(name, 19) ^ xxhash.Sum64String(value)
}

func addSpanFilterBits(filter []byte, hash uint64) {
	for shift := range 3 {
		bit := (hash >> (19 * shift)) % (8 * uint64(len(filter)))
		filter[bit/8] |= 1 << (bit % 8)
	}
}

func spanFilterContains(filter []byte, hash uint64) bool {
	for shift := range 3 {
		bit := (hash >> (19 * shift)) % (8 * uint64(len(filter)))
		if filter[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
	}
	return true
}

type sparseFilterTerm struct {
	name  uint64
	pairs []uint64
}

func sparseFilterTerms(matchers []*labels.Matcher, prefix bool) []sparseFilterTerm {
	var terms []sparseFilterTerm
	for _, m := range matchers {
		if m.Name == prom.NameLabel || m.Matches("") {
			// A missing label matches the empty string without a filter entry.
			continue
		}
		var values []string
		switch m.Type {
		case labels.MatchEqual:
			values = []string{m.Value}
		case labels.MatchRegexp:
			values = m.SetMatches()
			if prefix && len(values) == 0 && len(m.Prefix()) >= spanFilterPrefix {
				values = []string{m.Prefix()}
			}
		}
		if len(values) != 0 {
			term := sparseFilterTerm{name: xxhash.Sum64String(m.Name), pairs: make([]uint64, len(values))}
			for i, value := range values {
				if prefix {
					if len(value) < spanFilterPrefix {
						// An alternative shorter than the prefix is unrepresented.
						term.pairs = nil
						break
					}
					value = value[:spanFilterPrefix]
				}
				term.pairs[i] = spanFilterHash(term.name, value)
			}
			if len(term.pairs) != 0 {
				terms = append(terms, term)
			}
		}
	}
	return terms
}

func (f *spanFilter) matches(terms []sparseFilterTerm) bool {
	for _, term := range terms {
		if spanFilterContains(f.omitted[:], term.name) {
			continue
		}
		found := false
		for _, hash := range term.pairs {
			if spanFilterContains(f.pairs[:], hash) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}
