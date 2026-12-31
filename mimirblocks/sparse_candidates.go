package mimirblocks

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/index"
)

const (
	// Cap the amount of series decoding when other matchers are deferred.
	maxCandidateBytes = 64 << 10
	// Other cheap positive postings can shrink the candidate set before decoding.
	maxIntersectBytes = 4 << 20
)

var errPostingBudget = errors.New("candidate postings exceed read budget")

type postingGroup struct {
	offsets []int64
	bytes   int64
}

// candidatePostings intersects the shortest bounded positive groups. A
// positive matcher proves that any matching series occurs in its postings,
// so Visit can check the remaining predicates on the resulting series. If
// the intersection cannot bound that work, use the full postings plan.
func (s *sparseIndex) candidatePostings(ctx context.Context, matchers []*labels.Matcher) (index.Postings, error) {
	var groups []postingGroup
	finite := finitePostingsGroups(matchers)
	for _, m := range matchers {
		var values []string
		var prefix string
		if group, ok := finite[m.Name]; ok {
			if group.applied {
				continue
			}
			if len(group.values) == 0 {
				return index.EmptyPostings(), ctx.Err()
			}
			values = group.values
			group.applied = true
			finite[m.Name] = group
		} else {
			if m.Matches("") {
				continue
			}
			switch m.Type {
			case labels.MatchEqual:
				values = []string{m.Value}
			case labels.MatchRegexp:
				values, prefix = m.SetMatches(), m.Prefix()
			}
			if len(values) == 0 && prefix == "" {
				continue
			}
		}
		group, err := s.measurePostings(ctx, m, values, prefix)
		if errors.Is(err, errPostingBudget) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if len(group.offsets) == 0 {
			return index.EmptyPostings(), nil
		}
		groups = append(groups, group)
	}
	if len(groups) == 0 {
		return nil, nil
	}
	slices.SortStableFunc(groups, func(a, b postingGroup) int { return cmp.Compare(a.bytes, b.bytes) })
	needsBound := groups[0].bytes > maxCandidateBytes
	if needsBound && (len(groups) < 2 || groups[0].bytes+groups[1].bytes > maxIntersectBytes) {
		return nil, nil
	}
	var intersect []index.Postings
	remaining := int64(maxIntersectBytes)
	for _, group := range groups {
		if group.bytes > remaining {
			break
		}
		remaining -= group.bytes
		var sets []index.Postings
		for _, off := range group.offsets {
			p, err := s.readPosting(ctx, off)
			if err != nil {
				return nil, err
			}
			sets = append(sets, p)
		}
		intersect = append(intersect, index.Merge(ctx, sets...))
	}
	postings := index.Intersect(intersect...)
	if !needsBound {
		return postings, nil
	}
	return boundedCandidatePostings(ctx, postings, maxCandidateBytes/4)
}

// Lists that are individually too large can have a small intersection. Stop
// at the same series budget used for a single list before deferring matchers.
func boundedCandidatePostings(ctx context.Context, postings index.Postings, limit int) (index.Postings, error) {
	var refs []storage.SeriesRef
	for postings.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(refs) == limit {
			return nil, nil
		}
		refs = append(refs, postings.At())
	}
	if err := postings.Err(); err != nil {
		return nil, err
	}
	return index.NewListPostings(refs), ctx.Err()
}

func (s *sparseIndex) measurePostings(ctx context.Context, m *labels.Matcher, values []string, prefix string) (postingGroup, error) {
	var group postingGroup
	add := func(_ string, off int64) error {
		n, err := s.postingLength(ctx, off)
		if err != nil {
			return err
		}
		group.bytes += n
		if group.bytes > maxIntersectBytes {
			return errPostingBudget
		}
		group.offsets = append(group.offsets, off)
		return nil
	}
	for _, value := range values {
		if err := s.walkPostings(ctx, m.Name, value, true, add); err != nil {
			return postingGroup{}, err
		}
	}
	if len(values) != 0 {
		return group, nil
	}
	err := s.walkPostings(ctx, m.Name, prefix, false, func(value string, off int64) error {
		if m.Matches(value) {
			return add(value, off)
		}
		return nil
	})
	return group, err
}
