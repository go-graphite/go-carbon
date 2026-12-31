package mimirblocks

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"unsafe"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

// matching uses the native TSDB postings, including the distinction between
// absent labels and actual values when a matcher also matches the empty string.
func (b *Block) matching(ctx context.Context, matchers []*labels.Matcher) (index.Postings, bool, error) {
	if len(matchers) > 1 {
		var p index.Postings
		var err error
		switch reader := b.index.(type) {
		case fileIndex, *mappedFileIndex:
			p, err = fileCandidatePostings(ctx, reader, matchers)
		case *sparseIndex:
			p, err = reader.candidatePostings(ctx, matchers)
		}
		if err != nil || p != nil {
			return p, true, err
		}
	}
	p, err := b.matchingPostings(ctx, matchers)
	return p, false, err
}

// A broad predicate can open and checksum postings for millions of unrelated
// series. When exact matchers already bound the intersection, check the
// remaining predicates against those candidates' labels.
func fileCandidatePostings(ctx context.Context, f blockIndex, matchers []*labels.Matcher) (index.Postings, error) {
	broad := false
	for _, matcher := range matchers {
		if matcher.Type != labels.MatchEqual && matcher.Type != labels.MatchNotEqual && len(matcher.SetMatches()) == 0 ||
			matcher.Type == labels.MatchNotEqual && matcher.Value == "" {
			broad = true
			break
		}
	}
	if !broad {
		return nil, nil
	}

	var exact []index.Postings
	for _, matcher := range matchers {
		if matcher.Type != labels.MatchEqual || matcher.Value == "" {
			continue
		}
		p, err := f.Postings(ctx, matcher.Name, matcher.Value)
		if err != nil {
			return nil, err
		}
		if p == index.EmptyPostings() {
			return p, ctx.Err()
		}
		exact = append(exact, p)
	}
	if len(exact) == 0 {
		return nil, nil
	}
	return boundedCandidatePostings(ctx, index.Intersect(exact...), maxCandidateBytes/4)
}

func (b *Block) matchingPostings(ctx context.Context, matchers []*labels.Matcher) (index.Postings, error) {
	var include, exclude []index.Postings
	var finite map[string]finitePostingsGroup
	if _, sparse := b.index.(*sparseIndex); sparse && len(matchers) > 1 {
		finite = finitePostingsGroups(matchers)
	}
	for _, matcher := range matchers {
		if group, ok := finite[matcher.Name]; ok {
			// A nonempty finite positive predicate bounds this label. Apply
			// its sibling predicates to the values before opening postings.
			if group.applied {
				continue
			}
			if len(group.values) == 0 {
				return index.EmptyPostings(), ctx.Err()
			}
			p, err := b.index.Postings(ctx, matcher.Name, group.values...)
			if err != nil {
				return nil, err
			}
			include = append(include, p)
			group.applied = true
			finite[matcher.Name] = group
			continue
		}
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

type finitePostingsGroup struct {
	values  []string
	count   int
	applied bool
}

func finitePostingsGroups(matchers []*labels.Matcher) map[string]finitePostingsGroup {
	groups := make(map[string]finitePostingsGroup, len(matchers))
	for _, matcher := range matchers {
		group := groups[matcher.Name]
		group.count++
		var values []string
		switch matcher.Type {
		case labels.MatchEqual:
			if matcher.Value != "" {
				values = []string{matcher.Value}
			}
		case labels.MatchRegexp:
			if !matcher.Matches("") {
				values = matcher.SetMatches()
			}
		}
		if len(values) != 0 && (group.values == nil || len(values) < len(group.values)) {
			group.values = values
		}
		groups[matcher.Name] = group
	}
	for name, group := range groups {
		if group.count < 2 || group.values == nil {
			delete(groups, name)
			continue
		}
		group.values = slices.DeleteFunc(slices.Clone(group.values), func(value string) bool {
			for _, matcher := range matchers {
				if matcher.Name == name && !matcher.Matches(value) {
					return true
				}
			}
			return false
		})
		groups[name] = group
	}
	return groups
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
	if b.lazy != nil {
		open, err := b.lazy.source.acquire(ctx, b.lazy, nil)
		if errors.Is(err, errMissingHistoryBlock) {
			return nil
		}
		if err != nil {
			return err
		}
		defer open.release()
		b = open.block
	}
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("invalid TSDB series: %v", p)
		}
	}()
	postings, checkLabels, remember, err := b.visitPostings(ctx, matchers)
	if err != nil {
		return err
	}
	builder := labels.NewScratchBuilder(16)
	var metas []chunks.Meta
	var dst *[]chunks.Meta
	if withChunks {
		dst = &metas
	}
	var check []*labels.Matcher
	if checkLabels {
		check = matchers
	}
	var rows seriesRefs = postings
	var batch *sparseSeriesBatch
	if sparse, ok := b.index.(*sparseIndex); ok {
		batch = &sparseSeriesBatch{ctx: ctx, block: b, index: sparse, postings: postings, withChunks: withChunks}
		rows = batch
	}
	var scratch labels.Labels
	var refs []storage.SeriesRef
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		ref := rows.At()
		metas = metas[:0]
		seriesLabels, matches, err := b.visitSeries(ctx, ref, &builder, dst, check, &scratch, batch)
		if err != nil {
			return err
		}
		if !matches {
			continue
		}
		if remember.block != nil {
			if len(refs) == maxCachedRefs {
				remember = postingsKey{}
				refs = nil
			} else {
				refs = append(refs, ref)
			}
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
	if err := ctx.Err(); err != nil {
		return err
	}
	if remember.block != nil {
		cost := int64(len(remember.matchers)) + int64(cap(refs))*int64(unsafe.Sizeof(storage.SeriesRef(0)))
		b.lookups.postings.put(remember, refs, cost)
	}
	return nil
}

func matchesLabels(seriesLabels labels.Labels, matchers []*labels.Matcher) bool {
	for _, matcher := range matchers {
		if !matcher.Matches(seriesLabels.Get(matcher.Name)) {
			return false
		}
	}
	return true
}

func (b *Block) Labels(ctx context.Context, name string) (values []string, err error) {
	err = b.WithOpen(ctx, func(open *Block) error {
		values, err = open.index.Labels(ctx, name)
		return err
	})
	return values, err
}
