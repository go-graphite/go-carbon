package prompart

import (
	"cmp"
	"context"
	"crypto/sha256"
	"iter"
	"maps"
	"slices"
	"sort"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
)

func matcherKey(matchers []*labels.Matcher) [sha256.Size]byte {
	// Conjunction is order independent. Keep the validated matchers in their
	// original order for evaluation and canonicalize only the cache key.
	ordered := slices.Clone(matchers)
	compare := func(a, b *labels.Matcher) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Type, b.Type), cmp.Compare(a.Value, b.Value))
	}
	slices.SortFunc(ordered, compare)
	ordered = slices.CompactFunc(ordered, func(a, b *labels.Matcher) bool { return compare(a, b) == 0 })
	var scratch [192]byte
	key := scratch[:0]
	for _, m := range ordered {
		key = appendText(key, m.Name)
		key = append(key, byte(m.Type))
		key = appendText(key, m.Value)
	}
	return sha256.Sum256(key)
}

type rowRange struct{ start, end uint32 }

const rowRangeBytes = 8

// Prefer metric equality, then a metric regexp or negation. The remaining
// predicates still use the original Prometheus matchers.
func metricMatcher(matchers []*labels.Matcher) *labels.Matcher {
	var metric *labels.Matcher
	for _, m := range matchers {
		if m.Name == prom.NameLabel {
			if m.Type == labels.MatchEqual {
				return m
			}
			metric = m
		}
	}
	return metric
}

func (q *queryIndex) candidates(ctx context.Context, matchers []*labels.Matcher) ([]rowRange, error) {
	metric := metricMatcher(matchers)
	if metric != nil && metric.Type == labels.MatchEqual {
		return q.metricPostings(metric.Value), nil
	}
	all := []rowRange{{0, uint32(len(q.offsets) - 1)}}
	if metric == nil {
		return all, nil
	}
	var ranges []rowRange
	for name, postings := range q.metricPostingsSeq() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if metric.Matches(name) {
			// A metric can recur in many disjoint ranges when another label
			// sorts first. Keep temporary expansion proportional to the
			// dictionary and let the matcher filter a scan if it is larger.
			if len(postings) > q.metricCount()-len(ranges) {
				return all, nil
			}
			ranges = append(ranges, postings...)
		}
	}
	slices.SortFunc(ranges, func(a, b rowRange) int { return cmp.Compare(a.start, b.start) })
	return ranges, nil
}

func (q *queryIndex) metricCount() int { return len(q.metrics) + len(q.metricRows) }

func (q *queryIndex) metricName(i int) string {
	var start uint32
	if i != 0 {
		start = q.metricRows[i-1].textEnd
	}
	return q.metricText[start:q.metricRows[i].textEnd]
}

func (q *queryIndex) metricRangesAt(i int) []rowRange {
	var start uint32
	if i != 0 {
		start = q.metricRows[i-1].rangesEnd
	}
	return q.metricRanges[start:q.metricRows[i].rangesEnd]
}

func (q *queryIndex) metricPostings(name string) []rowRange {
	if q.metricRows == nil {
		return q.metrics[name]
	}
	i := sort.Search(len(q.metricRows), func(i int) bool { return q.metricName(i) >= name })
	if i < len(q.metricRows) && q.metricName(i) == name {
		return q.metricRangesAt(i)
	}
	return nil
}

func (q *queryIndex) metricPostingsSeq() iter.Seq2[string, []rowRange] {
	if q.metricRows == nil {
		return maps.All(q.metrics)
	}
	return func(yield func(string, []rowRange) bool) {
		for i := range q.metricRows {
			if !yield(q.metricName(i), q.metricRangesAt(i)) {
				return
			}
		}
	}
}

func (p *sealedPart) visitMatchingRows(ctx context.Context, plan selectPlan, window *sourceWindow, caches *readCaches, visit func(int, run) error) error {
	visitRow := func(row int) error {
		if window == nil {
			return visit(row, run{})
		}
		if plan.fastRows && p.mapped != nil {
			record, ok := p.mapped.runInWindow(row, *window)
			if !ok {
				return nil
			}
			return visit(row, record)
		}
		record := p.runAt(row)
		if !window.overlaps(record.MinMS, record.MaxMS) {
			return nil
		}
		return visit(row, record)
	}
	if p.index == nil {
		for row, key := range p.keys {
			if err := ctx.Err(); err != nil {
				return err
			}
			if p.matched || matchLabels(key, plan.matchers) {
				if err := visitRow(row); err != nil {
					return err
				}
			}
		}
		return nil
	}

	key := postingsKey{p.index, plan.postingsID}
	var postings *byteCache[postingsKey, postingsResult]
	if caches != nil && caches.postings.budget > 0 {
		postings = caches.postingsFor(key)
		if hits, ok := postings.get(key); ok {
			if window != nil {
				p.mapped.prefetchRowRecords(ctx, hits.ranges)
			}
			return visitPostings(ctx, hits.ranges, visitRow)
		}
	}
	matchers := plan.matchers
	candidates, err := p.index.candidates(ctx, matchers)
	if err != nil {
		return err
	}

	if p.mapped != nil {
		candidates, matchers, err = p.mapped.refinePairMatchers(ctx, candidates, matchers)
		if err != nil {
			return err
		}
	}
	if window != nil {
		p.mapped.prefetchRowRecords(ctx, candidates)
	}

	// Collect only an entry that can fit. Continue the same ordered walk when
	// a selector's postings exceed the cache budget.
	var hits []rowRange
	var maxRanges int
	cacheable := postings != nil && postings.budget >= cacheEntryOverhead
	if cacheable {
		maxRanges = int(min(int64(p.rowCount()), (postings.budget-cacheEntryOverhead)/rowRangeBytes))
	}
	var matches func(int) bool
	if len(candidates) != 0 && len(matchers) != 0 {
		matches = func(row int) bool { return p.index.matches(row, matchers) }
		if p.mapped != nil {
			matches = p.mapped.rowMatcher(matchers)
		}
	}
	err = visitPostings(ctx, candidates, func(row int) error {
		if matches != nil && !matches(row) {
			return nil
		}
		if cacheable {
			hits, cacheable = appendPosting(hits, uint32(row), maxRanges)
		}
		return visitRow(row)
	})
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if cacheable {
		postings.put(key, postingsResult{ranges: hits}, int64(cap(hits))*rowRangeBytes)
	}
	return nil
}

func visitPostings(ctx context.Context, ranges []rowRange, visit func(int) error) error {
	for _, span := range ranges {
		for row := span.start; row < span.end; row++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := visit(int(row)); err != nil {
				return err
			}
		}
	}
	return nil
}

func appendPosting(ranges []rowRange, row uint32, maxRanges int) ([]rowRange, bool) {
	n := len(ranges)
	if n != 0 && ranges[n-1].end == row {
		ranges[n-1].end++
		return ranges, true
	}
	if n == maxRanges {
		return nil, false
	}
	if n == cap(ranges) {
		grown := make([]rowRange, n, n+min(maxRanges-n, max(8, n)))
		copy(grown, ranges)
		ranges = grown
	}
	return append(ranges, rowRange{row, row + 1}), true
}
