package prompart

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
)

type selectPlan struct {
	tenant       string
	window       sourceWindow
	windows      *publicprom.ReadWindows
	matchers     []*labels.Matcher
	labelsOnly   bool
	sourceChunks bool
	fastRows     bool
	postingsID   [sha256.Size]byte
	s3Reads      s3QueryBudget
	rowBatch     []selectSourceRow // Already matched, window-checked rows for a local scan lane.
	visitSamples func(labels.Labels, []sample) bool
	visitFloats  func(labels.Labels, []points.Point)

	frameAdmission *frameAdmission
}

func planSelect(ctx context.Context, req prom.SelectRequest, cache *matcherCache) (selectPlan, error) {
	if err := ctx.Err(); err != nil {
		return selectPlan{}, err
	}
	matchers, err := cache.compile(req)
	if err != nil {
		return selectPlan{}, err
	}
	if err := validateSelect(req.Tenant, req.Start, req.End, matchers); err != nil {
		return selectPlan{}, fmt.Errorf("%w: %v", prom.ErrInvalidSelect, err)
	}
	return selectPlan{
		tenant: req.Tenant, window: sourceWindow{req.Start, req.End},
		matchers: matchers, labelsOnly: req.LabelsOnly,
	}, nil
}

func (p selectPlan) matchesBlock(b sealedBlock) bool {
	m := b.manifest
	return m.Tenant == p.tenant && m.SourceBounds.MinTime <= p.window.end && m.SourceBounds.MaxTime > p.window.start
}

type partQueryIndex interface {
	candidates(context.Context, []*labels.Matcher) ([]rowRange, error)
	matches(int, []*labels.Matcher) bool
	labelsAt(int, *labels.ScratchBuilder) labels.Labels
	collectLabels(int, string, map[string]struct{})
}

// queryIndex keeps one copy of each label symbol per part. Rows contain only
// symbol IDs. Metric postings are sorted, disjoint runs of row ordinals.
type queryIndex struct {
	offsets []uint32
	pairs   []uint32
	symbols []string
	metrics map[string][]rowRange
}

type queryIndexBuilder struct {
	index   queryIndex
	symbols map[string]uint32
}

func newQueryIndexBuilder() queryIndexBuilder {
	return queryIndexBuilder{
		index:   queryIndex{offsets: []uint32{0}, metrics: make(map[string][]rowRange)},
		symbols: make(map[string]uint32),
	}
}

func (b *queryIndexBuilder) add(key labels.Labels) error {
	q := &b.index
	ordinal := len(q.offsets) - 1
	if uint64(ordinal) >= math.MaxUint32 ||
		uint64(len(q.pairs))+2*uint64(key.Len()) > min(uint64(math.MaxInt), uint64(math.MaxUint32)) {
		return errors.New("sealed query index exceeds row or label capacity")
	}
	var metric string
	key.Range(func(l labels.Label) {
		name, value := b.symbol(l.Name), b.symbol(l.Value)
		q.pairs = append(q.pairs, name, value)
		if l.Name == prom.NameLabel {
			metric = q.symbols[value]
		}
	})
	q.offsets = append(q.offsets, uint32(len(q.pairs)))

	ranges := q.metrics[metric]
	row := uint32(ordinal)
	if n := len(ranges); n != 0 && ranges[n-1].end == row {
		ranges[n-1].end++
	} else {
		q.metrics[metric] = append(ranges, rowRange{row, row + 1})
	}
	return nil
}

func (b *queryIndexBuilder) symbol(value string) uint32 {
	if id, ok := b.symbols[value]; ok {
		return id
	}
	// The labels iterator may return substrings of a much larger row key.
	value = strings.Clone(value)
	id := uint32(len(b.index.symbols))
	b.symbols[value] = id
	b.index.symbols = append(b.index.symbols, value)
	return id
}

func (q *queryIndex) labelPairs(row int) []uint32 {
	return q.pairs[q.offsets[row]:q.offsets[row+1]]
}

func (p *sealedPart) labelsAt(row int, builder *labels.ScratchBuilder) labels.Labels {
	if p.index != nil {
		return p.index.labelsAt(row, builder)
	}
	return p.keys[row]
}

func (q *queryIndex) labelsAt(row int, builder *labels.ScratchBuilder) labels.Labels {
	builder.Reset()
	pairs := q.labelPairs(row)
	for i := 0; i < len(pairs); i += 2 {
		builder.Add(q.symbols[pairs[i]], q.symbols[pairs[i+1]])
	}
	return builder.Labels()
}

func (q *queryIndex) labelValue(pairs []uint32, name string) (string, bool) {
	i := sort.Search(len(pairs)/2, func(i int) bool {
		return q.symbols[pairs[2*i]] >= name
	})
	if i < len(pairs)/2 && q.symbols[pairs[2*i]] == name {
		return q.symbols[pairs[2*i+1]], true
	}
	return "", false
}

func (q *queryIndex) matches(row int, matchers []*labels.Matcher) bool {
	pairs := q.labelPairs(row)
	for _, matcher := range matchers {
		value, _ := q.labelValue(pairs, matcher.Name)
		if !matcher.Matches(value) {
			return false
		}
	}
	return true
}
