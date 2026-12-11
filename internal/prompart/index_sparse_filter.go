package prompart

import (
	"math/bits"

	"github.com/cespare/xxhash/v2"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
)

const spanFilterBytes = 4 * dataBlockSize

// Each range starts at a complete row. A positive matcher can rule out
// the range without opening its frames when all of its values are absent.
type spanFilter [64]byte

func spanFilterHash(name, value string) uint64 {
	return bits.RotateLeft64(xxhash.Sum64String(name), 19) ^ xxhash.Sum64String(value)
}

func (f *spanFilter) add(hash uint64) {
	for shift := range 3 {
		bit := (hash >> (9 * shift)) & (8*uint64(len(f)) - 1)
		f[bit/8] |= 1 << (bit % 8)
	}
}

func (f *spanFilter) contains(hash uint64) bool {
	for shift := range 3 {
		bit := (hash >> (9 * shift)) & (8*uint64(len(f)) - 1)
		if f[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
	}
	return true
}

func sparseFilterTerms(matchers []*labels.Matcher) [][]uint64 {
	var terms [][]uint64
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
		}
		if len(values) != 0 {
			hashes := make([]uint64, len(values))
			for i, value := range values {
				hashes[i] = spanFilterHash(m.Name, value)
			}
			terms = append(terms, hashes)
		}
	}
	return terms
}

func (f *spanFilter) matches(terms [][]uint64) bool {
	for _, term := range terms {
		found := false
		for _, hash := range term {
			if f.contains(hash) {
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
