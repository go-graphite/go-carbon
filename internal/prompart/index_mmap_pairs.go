package prompart

import (
	"cmp"
	"context"
	"slices"
	"sort"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
)

func (m *mappedIndex) validatePairPostings(ctx context.Context) (uint64, error) {
	var covered uint64
	var previousName string
	var pair, postingEnd uint32
	n := uint32(len(m.pairs) / imagePairBytes)
	numSymbols := uint32(len(m.symbolEnds) / 4)
	rows := uint32(m.rowCount())
	for pos := 0; pos < len(m.pairNames); pos += imagePairNameBytes {
		field := m.pairNames[pos:]
		id, end := imageOrder.Uint32(field), imageOrder.Uint32(field[4:])
		if id >= numSymbols || end <= pair || end > n {
			return 0, errIndexImage
		}
		name := m.symbol(id)
		if name <= previousName || name == prom.NameLabel {
			return 0, errIndexImage
		}
		var lastHash, lastValue uint32
		first := pair
		for ; pair < end; pair++ {
			if pair%4096 == 0 {
				if err := ctx.Err(); err != nil {
					return 0, err
				}
			}
			field := m.pairs[int(pair)*imagePairBytes:]
			hash, value, next := imageOrder.Uint32(field), imageOrder.Uint32(field[4:]), imageOrder.Uint32(field[8:])
			if value >= numSymbols || next <= postingEnd || uint64(next) > uint64(len(m.pairPostings)) ||
				(next-postingEnd != 4 && (next-postingEnd)%rowRangeBytes != 0) ||
				(pair > first && (hash < lastHash || hash == lastHash && value <= lastValue)) {
				return 0, errIndexImage
			}
			if text := m.symbol(value); text == "" || imagePairHash(text) != hash {
				return 0, errIndexImage
			}
			postings := mappedRowRanges(m.pairPostings[postingEnd:next])
			var last uint32
			for i := range postings.len() {
				if i%4096 == 0 && i != 0 {
					if err := ctx.Err(); err != nil {
						return 0, err
					}
				}
				span := postings.at(i)
				if span.start >= span.end || span.end > rows || i > 0 && span.start <= last {
					return 0, errIndexImage
				}
				covered += uint64(span.end - span.start)
				last = span.end
			}
			lastHash, lastValue, postingEnd = hash, value, next
		}
		if len(m.pairValueOrder) != 0 {
			var previous string
			for i := first; i < end; i++ {
				if i%4096 == 0 {
					if err := ctx.Err(); err != nil {
						return 0, err
					}
				}
				ordinal := m.pairValueOrdinal(int(i))
				if ordinal < first || ordinal >= end {
					return 0, errIndexImage
				}
				value := m.pairText(int(ordinal))
				if value <= previous {
					return 0, errIndexImage
				}
				previous = value
			}
		}
		previousName = name
	}
	if pair != n || uint64(postingEnd) != uint64(len(m.pairPostings)) {
		return 0, errIndexImage
	}
	return covered, nil
}

type mappedRowRanges []byte

func (p mappedRowRanges) len() int {
	if len(p) == 4 {
		return 1
	}
	return len(p) / rowRangeBytes
}

func (p mappedRowRanges) at(i int) rowRange {
	if len(p) == 4 {
		row := imageOrder.Uint32(p)
		return rowRange{row, row + 1}
	}
	return imagePosting(p[i*rowRangeBytes:])
}

type mappedPostingGroup struct {
	lists []mappedRowRanges
	cost  int
}

func (g *mappedPostingGroup) add(list mappedRowRanges) {
	if len(list) != 0 {
		g.lists = append(g.lists, list)
		g.cost += list.len()
	}
}

// A group is the union of a matcher's finite set. Every group is a superset
// of rows that pass the full selector. Matchers that accept a missing
// label cannot use these postings and are checked by the normal row matcher.
func (m *mappedIndex) pairCandidates(ctx context.Context, matchers []*labels.Matcher) ([]rowRange, error) {
	metric := metricMatcher(matchers)
	var groups []mappedPostingGroup
	if metric != nil && metric.Type == labels.MatchEqual {
		list := m.metricEquality(metric.Value)
		if len(list) == 0 {
			return nil, nil
		}
		groups = append(groups, mappedPostingGroup{[]mappedRowRanges{list}, len(list) / rowRangeBytes})
	}
	for _, matcher := range matchers {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var value [1]string
		var values []string
		switch matcher.Type {
		case labels.MatchEqual:
			if matcher.Name == prom.NameLabel || matcher.Value == "" {
				continue
			}
			value[0] = matcher.Value
			values = value[:]
		case labels.MatchRegexp:
			if matcher.Matches("") {
				continue
			}
			values = matcher.SetMatches()
			if len(values) == 0 {
				continue
			}
			slices.Sort(values)
			values = slices.Compact(values)
		default:
			continue
		}

		var group mappedPostingGroup
		if matcher.Name == prom.NameLabel {
			for _, value := range values {
				group.add(m.metricEquality(value))
			}
		} else {
			first, end := m.pairName(matcher.Name)
			if first == end {
				return nil, nil
			}
			for _, value := range values {
				group.add(m.pairValue(first, end, value))
			}
		}
		if group.cost == 0 {
			return nil, nil
		}
		groups = append(groups, group)
	}
	if len(groups) == 0 {
		return m.metricCandidates(ctx, matchers)
	}
	slices.SortStableFunc(groups, func(a, b mappedPostingGroup) int { return cmp.Compare(a.cost, b.cost) })
	var ranges, scratch []rowRange
	for i, group := range groups {
		for _, list := range group.lists {
			if i == 0 {
				for j := range list.len() {
					if j%4096 == 0 {
						if err := ctx.Err(); err != nil {
							return nil, err
						}
					}
					scratch = append(scratch, list.at(j))
				}
			} else {
				var err error
				scratch, err = intersectMappedRanges(ctx, scratch, ranges, list)
				if err != nil {
					return nil, err
				}
			}
		}
		if len(scratch) == 0 {
			return nil, nil
		}
		if len(group.lists) > 1 {
			scratch = mergeMappedRanges(scratch)
		}
		ranges, scratch = scratch, ranges[:0]
	}
	return ranges, ctx.Err()
}

func (m *mappedIndex) pairName(name string) (int, int) {
	n := len(m.pairNames) / imagePairNameBytes
	nameAt := func(i int) string {
		return m.symbol(imageOrder.Uint32(m.pairNames[i*imagePairNameBytes:]))
	}
	i := sort.Search(n, func(i int) bool { return nameAt(i) >= name })
	if i == n || nameAt(i) != name {
		return 0, 0
	}
	var start int
	if i != 0 {
		start = int(imageOrder.Uint32(m.pairNames[i*imagePairNameBytes-4:]))
	}
	return start, int(imageOrder.Uint32(m.pairNames[i*imagePairNameBytes+4:]))
}

func (m *mappedIndex) pairValue(first, end int, value string) mappedRowRanges {
	hash := imagePairHash(value)
	i := first + sort.Search(end-first, func(i int) bool {
		return imageOrder.Uint32(m.pairs[(first+i)*imagePairBytes:]) >= hash
	})
	for ; i < end; i++ {
		field := m.pairs[i*imagePairBytes:]
		if imageOrder.Uint32(field) != hash {
			break
		}
		if m.symbol(imageOrder.Uint32(field[4:])) == value {
			return m.pairPosting(i)
		}
	}
	return nil
}

func (m *mappedIndex) pairPosting(i int) mappedRowRanges {
	var start uint32
	if i > 0 {
		start = imageOrder.Uint32(m.pairs[i*imagePairBytes-4:])
	}
	return m.pairPostings[start:imageOrder.Uint32(m.pairs[i*imagePairBytes+8:])]
}

// Skip across disjoint runs without expanding them into row IDs.
func intersectMappedRanges(ctx context.Context, out, left []rowRange, right mappedRowRanges) ([]rowRange, error) {
	var i, j int
	n := right.len()
	for step := 0; i < len(left) && j < n; step++ {
		if step%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		a, b := left[i], right.at(j)
		switch {
		case a.end <= b.start:
			i++
			if i < len(left) && left[i].end <= b.start {
				i += sort.Search(len(left)-i, func(k int) bool { return left[i+k].end > b.start })
			}
		case b.end <= a.start:
			j++
			if j < n && right.at(j).end <= a.start {
				j += sort.Search(n-j, func(k int) bool { return right.at(j+k).end > a.start })
			}
		default:
			out = append(out, rowRange{max(a.start, b.start), min(a.end, b.end)})
			if a.end <= b.end {
				i++
			}
			if b.end <= a.end {
				j++
			}
		}
	}
	return out, nil
}

func mergeMappedRanges(ranges []rowRange) []rowRange {
	slices.SortFunc(ranges, func(a, b rowRange) int { return cmp.Compare(a.start, b.start) })
	out := ranges[:1]
	for _, span := range ranges[1:] {
		last := &out[len(out)-1]
		if span.start <= last.end {
			last.end = max(last.end, span.end)
		} else {
			out = append(out, span)
		}
	}
	return out
}
