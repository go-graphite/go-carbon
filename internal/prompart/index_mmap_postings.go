package prompart

import (
	"cmp"
	"context"
	"slices"
	"sort"

	"github.com/prometheus/prometheus/model/labels"
)

// Each directory entry has a symbol ID and the end byte of its ordered,
// disjoint row ranges. Metric names are in byte order.
func (m *mappedIndex) metricName(i int) string {
	return m.symbol(imageOrder.Uint32(m.metrics[i*8:]))
}

func (m *mappedIndex) metricPostings(i int) []byte {
	var start uint32
	if i != 0 {
		start = imageOrder.Uint32(m.metrics[i*8-4:])
	}
	end := imageOrder.Uint32(m.metrics[i*8+4:])
	return m.postings[start:end]
}

func imagePosting(b []byte) rowRange {
	return rowRange{imageOrder.Uint32(b), imageOrder.Uint32(b[4:])}
}

func (m *mappedIndex) validatePostings(ctx context.Context) error {
	var previousName string
	var previousEnd uint32
	var covered uint64
	rows := uint32(m.rowCount())
	for i := range len(m.metrics) / 8 {
		if err := ctx.Err(); err != nil {
			return err
		}
		field := m.metrics[i*8:]
		id, end := imageOrder.Uint32(field), imageOrder.Uint32(field[4:])
		if uint64(id) >= uint64(len(m.symbolEnds)/4) || end <= previousEnd ||
			uint64(end) > uint64(len(m.postings)) || end%rowRangeBytes != 0 {
			return errIndexImage
		}
		name := m.symbol(id)
		if i > 0 && name <= previousName {
			return errIndexImage
		}
		var last uint32
		for j := previousEnd; j < end; j += rowRangeBytes {
			span := imagePosting(m.postings[j:])
			if (j > previousEnd && span.start <= last) || span.start >= span.end || span.end > rows {
				return errIndexImage
			}
			covered += uint64(span.end - span.start)
			last = span.end
		}
		previousEnd, previousName = end, name
	}
	if uint64(previousEnd) != uint64(len(m.postings)) || covered != uint64(rows) {
		return errIndexImage
	}
	return nil
}

func (m *mappedIndex) candidates(ctx context.Context, matchers []*labels.Matcher) ([]rowRange, error) {
	if len(m.pairNames) != 0 {
		return m.pairCandidates(ctx, matchers)
	}
	return m.metricCandidates(ctx, matchers)
}

func (m *mappedIndex) metricEquality(value string) []byte {
	n := len(m.metrics) / 8
	i := sort.Search(n, func(i int) bool { return m.metricName(i) >= value })
	if i == n || m.metricName(i) != value {
		return nil
	}
	return m.metricPostings(i)
}

func (m *mappedIndex) metricCandidates(ctx context.Context, matchers []*labels.Matcher) ([]rowRange, error) {
	all := []rowRange{{0, uint32(m.rowCount())}}
	metric := metricMatcher(matchers)
	if metric == nil {
		return all, nil
	}
	n := len(m.metrics) / 8
	if metric.Type == labels.MatchEqual {
		data := m.metricEquality(metric.Value)
		if len(data) == 0 {
			return nil, nil
		}
		out := make([]rowRange, 0, len(data)/rowRangeBytes)
		for len(data) != 0 {
			out = append(out, imagePosting(data))
			data = data[rowRangeBytes:]
		}
		return out, nil
	}
	var ranges []rowRange
	for i := range n {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if metric.Matches(m.metricName(i)) {
			data := m.metricPostings(i)
			if len(data)/rowRangeBytes > n-len(ranges) {
				return all, nil
			}
			for len(data) != 0 {
				ranges = append(ranges, imagePosting(data))
				data = data[rowRangeBytes:]
			}
		}
	}
	slices.SortFunc(ranges, func(a, b rowRange) int { return cmp.Compare(a.start, b.start) })
	return ranges, nil
}
