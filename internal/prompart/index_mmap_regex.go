package prompart

import (
	"context"
	"sort"
	"strings"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
)

func (m *mappedIndex) pairValueOrdinal(i int) uint32 {
	return imageOrder.Uint32(m.pairValueOrder[i*4:])
}

func (m *mappedIndex) pairText(ordinal int) string {
	return m.symbol(imageOrder.Uint32(m.pairs[ordinal*imagePairBytes+4:]))
}

// Refine the shortlist left by the cheap positive postings. Only matchers
// proved by the value walk can be removed from per-row verification.
func (m *mappedIndex) refinePairMatchers(ctx context.Context, candidates []rowRange, matchers []*labels.Matcher) ([]rowRange, []*labels.Matcher, error) {
	if len(m.pairValueOrder) == 0 || len(candidates) == 0 {
		return candidates, matchers, nil
	}
	var residual []*labels.Matcher
	for i, matcher := range matchers {
		refined, ok, err := m.refinePairMatcher(ctx, candidates, matcher)
		if err != nil {
			return nil, nil, err
		}
		if !ok {
			if residual != nil {
				residual = append(residual, matcher)
			}
			continue
		}
		if len(refined) == 0 {
			return nil, nil, nil
		}
		if residual == nil {
			residual = make([]*labels.Matcher, i, len(matchers)-1)
			copy(residual, matchers[:i])
		}
		candidates = refined
	}
	if residual == nil {
		residual = matchers
	}
	return candidates, residual, nil
}

func (m *mappedIndex) refinePairMatcher(ctx context.Context, candidates []rowRange, matcher *labels.Matcher) ([]rowRange, bool, error) {
	if matcher.Name == prom.NameLabel || (matcher.Type != labels.MatchRegexp && matcher.Type != labels.MatchNotRegexp) {
		return nil, false, nil
	}
	missing := matcher.Matches("")
	if matcher.Type == labels.MatchRegexp && !missing && len(matcher.SetMatches()) != 0 {
		return nil, false, nil // Already used by the finite-set posting path.
	}
	var rows int
	for _, span := range candidates {
		rows += int(span.end - span.start)
	}
	// The prefix seek can fault pair and symbol pages before it knows how
	// many values match. Let a small shortlist use the existing row scan.
	const minRowsForValueWalk = 1024
	if rows < minRowsForValueWalk {
		return nil, false, nil
	}
	first, end := m.pairName(matcher.Name)
	// If missing values match, subtract only the non-empty values that fail.
	// In either case, a positive regular expression's prefix narrows the
	// lookup precisely when the desired postings correspond to its matches.
	if (matcher.Type == labels.MatchNotRegexp) == missing {
		if prefix := matcher.Prefix(); prefix != "" {
			textAt := func(i int) string { return m.pairText(int(m.pairValueOrdinal(i))) }
			first += sort.Search(end-first, func(i int) bool { return textAt(first+i) >= prefix })
			end = first + sort.Search(end-first, func(i int) bool { return !strings.HasPrefix(textAt(first+i), prefix) })
		}
	}
	if first == end {
		if missing {
			return candidates, true, nil
		}
		return nil, true, nil
	}

	// Charge the walk for both text comparisons and posting spans.
	budget := rows - (end - first)
	if budget < 0 {
		return nil, false, nil
	}
	var group mappedPostingGroup
	for i := first; i < end; i++ {
		if (i-first)%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, false, err
			}
		}
		ordinal := int(m.pairValueOrdinal(i))
		if matcher.Matches(m.pairText(ordinal)) != missing {
			group.add(m.pairPosting(ordinal))
			if group.cost > budget {
				return nil, false, nil
			}
		}
	}
	var matched []rowRange
	for _, list := range group.lists {
		var err error
		matched, err = intersectMappedRanges(ctx, matched, candidates, list)
		if err != nil {
			return nil, false, err
		}
	}
	if len(matched) > 1 {
		matched = mergeMappedRanges(matched)
	}
	if missing {
		matched = subtractMatchedRanges(candidates, matched)
	}
	return matched, true, ctx.Err()
}

// Both inputs are ordered and removed is a subset of candidates.
func subtractMatchedRanges(candidates, removed []rowRange) []rowRange {
	if len(removed) == 0 {
		return candidates
	}
	var out []rowRange
	for _, span := range candidates {
		start := span.start
		for len(removed) != 0 && removed[0].start < span.end {
			if start < removed[0].start {
				out = append(out, rowRange{start, removed[0].start})
			}
			start = removed[0].end
			if start > span.end {
				break
			}
			removed = removed[1:]
		}
		if start < span.end {
			out = append(out, rowRange{start, span.end})
		}
	}
	return out
}
