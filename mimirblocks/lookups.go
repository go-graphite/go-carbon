package mimirblocks

import (
	"context"
	"fmt"
	"slices"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

// matching uses the native TSDB postings, including the distinction between
// absent labels and actual values when a matcher also matches the empty string.
func (b *Block) matching(ctx context.Context, matchers []*labels.Matcher) (index.Postings, error) {
	if sparse, ok := b.index.(*sparseIndex); ok && len(matchers) > 1 {
		p, err := sparse.candidatePostings(ctx, matchers)
		if err != nil || p != nil {
			return p, err
		}
	}
	return b.matchingPostings(ctx, matchers)
}

func (b *Block) matchingPostings(ctx context.Context, matchers []*labels.Matcher) (index.Postings, error) {
	var include, exclude []index.Postings
	for _, matcher := range matchers {
		if matcher.Matches("") {
			p, err := b.excludedPostings(ctx, matcher)
			if err != nil {
				return nil, err
			}
			exclude = append(exclude, p)
			continue
		}
		switch matcher.Type {
		case labels.MatchEqual:
			p, err := b.index.Postings(ctx, matcher.Name, matcher.Value)
			if err != nil {
				return nil, err
			}
			include = append(include, p)
			continue
		case labels.MatchRegexp:
			if values := matcher.SetMatches(); len(values) != 0 {
				p, err := b.index.Postings(ctx, matcher.Name, slices.Clone(values)...)
				if err != nil {
					return nil, err
				}
				include = append(include, p)
				continue
			}
		}
		var prefix string
		if matcher.Type == labels.MatchRegexp {
			prefix = matcher.Prefix()
		}
		p := b.labelMatching(ctx, matcher.Name, prefix, matcher.Matches)
		if err := p.Err(); err != nil {
			return nil, err
		}
		include = append(include, p)
	}
	if len(include) == 0 {
		name, value := index.AllPostingsKey()
		p, err := b.index.Postings(ctx, name, value)
		if err != nil {
			return nil, err
		}
		include = append(include, p)
	}
	p := index.Intersect(include...)
	if len(exclude) != 0 {
		p = index.Without(p, index.Merge(ctx, exclude...))
	}
	return p, nil
}

func (b *Block) excludedPostings(ctx context.Context, matcher *labels.Matcher) (index.Postings, error) {
	// A matcher that accepts an absent label can exclude a finite set
	// without walking every value in the label's postings directory.
	switch matcher.Type {
	case labels.MatchNotEqual:
		return b.index.Postings(ctx, matcher.Name, matcher.Value)
	case labels.MatchNotRegexp:
		if values := matcher.SetMatches(); len(values) != 0 {
			return b.index.Postings(ctx, matcher.Name, slices.Clone(values)...)
		}
	}
	var prefix string
	if matcher.Type == labels.MatchNotRegexp {
		// The excluded values match the positive regexp.
		prefix = matcher.Prefix()
	}
	p := b.labelMatching(ctx, matcher.Name, prefix, func(value string) bool {
		return !matcher.Matches(value)
	})
	return p, p.Err()
}

func (b *Block) labelMatching(ctx context.Context, name, prefix string, match func(string) bool) index.Postings {
	if sparse, ok := b.index.(*sparseIndex); ok && prefix != "" {
		return sparse.postingsForLabelMatching(ctx, name, prefix, match)
	}
	return b.index.PostingsForLabelMatching(ctx, name, match)
}

// Visit walks matching label sets in the block's series order. The chunk
// metadata slice is borrowed until visit returns. Discovery can skip chunks.
func (b *Block) Visit(ctx context.Context, matchers []*labels.Matcher, withChunks bool,
	visit func(labels.Labels, []chunks.Meta, tombstones.Intervals) error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("invalid TSDB series: %v", p)
		}
	}()
	matching := b.matching
	series := b.index.Series
	if b.lookups != nil {
		matching = b.cachedMatching
		series = b.cachedSeries
	}
	postings, err := matching(ctx, matchers)
	if err != nil {
		return err
	}
	builder := labels.NewScratchBuilder(16)
	var metas []chunks.Meta
	var dst *[]chunks.Meta
	if withChunks {
		dst = &metas
	}
	_, checkLabels := b.index.(*sparseIndex)
	for postings.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		ref := postings.At()
		metas = metas[:0]
		if err := series(ctx, ref, &builder, dst); err != nil {
			return err
		}
		seriesLabels := builder.Labels()
		if checkLabels && !matchesLabels(seriesLabels, matchers) {
			continue
		}
		var deleted tombstones.Intervals
		if withChunks {
			deleted, err = b.stones.Get(ref)
			if err != nil {
				return err
			}
			for i, m := range metas {
				if m.MinTime < b.min || m.MaxTime >= b.max || m.MinTime > m.MaxTime ||
					i > 0 && m.MinTime <= metas[i-1].MaxTime {
					return fmt.Errorf("series %d has invalid TSDB chunk bounds", ref)
				}
			}
		}
		if err := visit(seriesLabels, metas, deleted); err != nil {
			return err
		}
	}
	if err := postings.Err(); err != nil {
		return err
	}
	return ctx.Err()
}

func matchesLabels(seriesLabels labels.Labels, matchers []*labels.Matcher) bool {
	for _, matcher := range matchers {
		if !matcher.Matches(seriesLabels.Get(matcher.Name)) {
			return false
		}
	}
	return true
}

func (b *Block) Labels(ctx context.Context, name string) ([]string, error) {
	return b.index.Labels(ctx, name)
}
