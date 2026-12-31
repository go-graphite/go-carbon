package prompart

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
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
	catalogLease    *catalogReadLease
	tenant          string
	window          sourceWindow
	windows         *publicprom.ReadWindows
	matchers        []*labels.Matcher
	labelsOnly      bool
	sourceChunks    bool
	fastRows        bool
	postingsID      [sha256.Size]byte
	s3Reads         s3QueryBudget
	s3Batch         *s3SelectBatch
	rowBatch        []selectSourceRow // Already matched, window-checked rows for a local scan lane.
	activeSeals     *activeSealSelection
	activeRows      []activeSelectRow
	gatherActive    bool
	activeDropEmpty bool
	visitSamples    func(labels.Labels, []sample) bool
	visitFloats     func(labels.Labels, []points.Point)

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
		return selectPlan{}, fmt.Errorf("%w: %s", prom.ErrInvalidSelect, err.Error())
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

	// Writable parts can store the same dictionary as packed text and offsets.
	symbolEnds   []uint32
	symbolText   string
	metricRows   []sealedMetric
	metricText   string
	metricRanges []rowRange
}

type queryIndexBuilder struct {
	index       queryIndex
	symbols     map[string]uint32
	borrowKeys  bool
	symbolBytes int
	previous    []sealQueryPair
}

type sealQueryPair struct {
	name, value     string
	nameID, valueID uint32
}

func newQueryIndexBuilder() queryIndexBuilder {
	return queryIndexBuilder{
		index:   queryIndex{offsets: []uint32{0}, metrics: make(map[string][]rowRange)},
		symbols: make(map[string]uint32),
	}
}

var errQueryIndexCapacity = errors.New("sealed query index exceeds row or label capacity")

// The sealer already owns validated keys. Size the row arrays exactly and
// borrow their strings until the index can copy the distinct symbols together.
func newSealQueryIndexBuilder(ctx context.Context, keys []labels.Labels) (queryIndexBuilder, error) {
	if uint64(len(keys)) > math.MaxUint32 || len(keys) == math.MaxInt {
		return queryIndexBuilder{}, errQueryIndexCapacity
	}
	var pairs uint64
	for i, key := range keys {
		if i%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return queryIndexBuilder{}, err
			}
		}
		pairs += 2 * uint64(key.Len())
		if pairs > min(uint64(math.MaxInt), uint64(math.MaxUint32)) {
			return queryIndexBuilder{}, errQueryIndexCapacity
		}
	}

	return newCountedSealQueryIndexBuilder(ctx, len(keys), pairs/2)
}

// A live head can carry the total it counted while assembling its sorted keys.
func newCountedSealQueryIndexBuilder(ctx context.Context, rows int, labelCount uint64) (queryIndexBuilder, error) {
	if uint64(rows) > math.MaxUint32 || rows == math.MaxInt ||
		labelCount > min(uint64(math.MaxInt), uint64(math.MaxUint32))/2 {
		return queryIndexBuilder{}, errQueryIndexCapacity
	}
	if rows != 0 {
		if err := ctx.Err(); err != nil {
			return queryIndexBuilder{}, err
		}
	}
	pairs := 2 * int(labelCount)
	// Rows bound the metric cardinality, but many rows share the same
	// metric and symbols. Use bounded hints for the dictionaries.
	symbols := min(pairs, rows, 1024)
	return queryIndexBuilder{
		index: queryIndex{
			offsets: make([]uint32, 1, rows+1),
			pairs:   make([]uint32, 0, pairs),
			symbols: make([]string, 0, symbols),
			metrics: make(map[string][]rowRange, min(rows, 64)),
		},
		symbols:    make(map[string]uint32, symbols),
		borrowKeys: true,
	}, nil
}

func (b *queryIndexBuilder) add(key labels.Labels) error {
	q := &b.index
	if uint64(len(q.offsets)-1) >= math.MaxUint32 ||
		uint64(len(q.pairs))+2*uint64(key.Len()) > min(uint64(math.MaxInt), uint64(math.MaxUint32)) {
		return errQueryIndexCapacity
	}
	var metric string
	key.Range(func(l labels.Label) { b.addPair(l.Name, l.Value, &metric) })
	b.endRow(metric)
	return nil
}

// Intern borrowed field strings directly. Only new symbols are copied, and
// the prior row's interned pairs are enough to check canonical tuple order.
func (b *queryIndexBuilder) addSourceRow(key *sourceRowKeyScratch) error {
	q := &b.index
	row := len(q.offsets) - 1
	n := len(q.pairs)
	if uint64(row) >= math.MaxUint32 ||
		uint64(n)+2*uint64(len(key.pairs)) > min(uint64(math.MaxInt), uint64(math.MaxUint32)) {
		return errQueryIndexCapacity
	}
	var metric string
	for _, p := range key.pairs {
		b.addPair(key.string(p.start, p.nameEnd), key.string(p.value, p.end), &metric)
	}
	if row > 0 && q.comparePairs(q.labelPairs(row-1), q.pairs[n:]) >= 0 {
		return errors.New("unordered source row keys")
	}
	b.endRow(metric)
	return nil
}

func (q *queryIndex) comparePairs(a, b []uint32) int {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return strings.Compare(q.symbols[a[i]], q.symbols[b[i]])
		}
	}
	return cmp.Compare(len(a), len(b))
}

// appendSealRowKey writes the source row key and interns its symbols in one
// walk of the head labels. A nil builder writes only the source key.
func (b *queryIndexBuilder) appendSealRowKey(dst []byte, key labels.Labels) []byte {
	prefix := len(dst)
	dst = append(dst, 0)
	var metric string
	count := 0
	key.Range(func(l labels.Label) {
		dst = appendText(dst, l.Name)
		dst = appendText(dst, l.Value)
		if b != nil {
			valueID := b.addSealPair(count, l)
			if l.Name == prom.NameLabel {
				metric = b.index.symbols[valueID]
			}
		}
		count++
	})
	if b != nil {
		b.previous = b.previous[:count]
		b.endRow(metric)
	}
	if count < 128 {
		dst[prefix] = byte(count)
		return dst
	}
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], uint64(count))
	dst = append(dst, buf[1:n]...)
	copy(dst[prefix+n:], dst[prefix+1:len(dst)-(n-1)])
	copy(dst[prefix:], buf[:n])
	return dst
}

func (b *queryIndexBuilder) addSealPair(i int, l labels.Label) uint32 {
	if i == len(b.previous) {
		nameID, valueID := b.symbol(l.Name), b.symbol(l.Value)
		b.previous = append(b.previous, sealQueryPair{l.Name, l.Value, nameID, valueID})
	}
	p := &b.previous[i]
	if l.Name != p.name {
		p.name, p.nameID = l.Name, b.symbol(l.Name)
	}
	if l.Value != p.value {
		p.value, p.valueID = l.Value, b.symbol(l.Value)
	}
	b.index.pairs = append(b.index.pairs, p.nameID, p.valueID)
	return p.valueID
}

func (b *queryIndexBuilder) addPair(name, value string, metric *string) {
	nameID, valueID := b.symbol(name), b.symbol(value)
	b.index.pairs = append(b.index.pairs, nameID, valueID)
	if name == prom.NameLabel {
		*metric = b.index.symbols[valueID]
	}
}

func (b *queryIndexBuilder) endRow(metric string) {
	q := &b.index
	row := uint32(len(q.offsets) - 1)
	q.offsets = append(q.offsets, uint32(len(q.pairs)))
	ranges := q.metrics[metric]
	if n := len(ranges); n != 0 && ranges[n-1].end == row {
		ranges[n-1].end++
	} else {
		q.metrics[metric] = append(ranges, rowRange{row, row + 1})
	}
}

func (b *queryIndexBuilder) symbol(value string) uint32 {
	if id, ok := b.symbols[value]; ok {
		return id
	}
	if b.borrowKeys {
		b.symbolBytes += len(value)
	} else {
		// The labels iterator can return substrings of a much larger row key.
		value = strings.Clone(value)
	}
	id := uint32(len(b.index.symbols))
	b.symbols[value] = id
	b.index.symbols = append(b.index.symbols, value)
	return id
}

func (b *queryIndexBuilder) finishSeal() *queryIndex {
	b.index.ownSymbols(b.symbolBytes, b.symbols)
	b.symbols = nil
	b.previous = nil
	return &b.index
}

func (q *queryIndex) ownSymbols(size int, ids map[string]uint32) {
	var arena strings.Builder
	arena.Grow(size)
	borrowed := q.symbols
	if len(borrowed) != cap(borrowed) {
		q.symbols = make([]string, len(borrowed))
	}
	for id, text := range borrowed {
		if text == "" {
			q.symbols[id] = ""
			continue
		}
		start := arena.Len()
		arena.WriteString(text)
		q.symbols[id] = arena.String()[start:]
	}
	metrics := make(map[string][]rowRange, len(q.metrics))
	for metric, ranges := range q.metrics {
		owned := ""
		if metric != "" {
			if ids != nil {
				owned = q.symbols[ids[metric]]
			} else {
				owned = strings.Clone(metric)
			}
		}
		metrics[owned] = ranges
	}
	q.metrics = metrics
}

func (q *queryIndex) mappedSymbols() bool { return q.symbolEnds != nil }

func (q *queryIndex) symbolCount() int { return len(q.symbols) + len(q.symbolEnds) }

func (q *queryIndex) symbolAt(id uint32) string {
	if !q.mappedSymbols() {
		return q.symbols[id]
	}
	var start uint32
	if id != 0 {
		start = q.symbolEnds[id-1]
	}
	return q.symbolText[start:q.symbolEnds[id]]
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
	add := func(builder *labels.ScratchBuilder) {
		pairs := q.labelPairs(row)
		for i := 0; i < len(pairs); i += 2 {
			builder.Add(q.symbolAt(pairs[i]), q.symbolAt(pairs[i+1]))
		}
	}
	if q.mappedSymbols() {
		return handoffLabels(builder, add)
	}
	builder.Reset()
	add(builder)
	return builder.Labels()
}

func (q *queryIndex) labelValue(pairs []uint32, name string) (string, bool) {
	i := sort.Search(len(pairs)/2, func(i int) bool {
		return q.symbolAt(pairs[2*i]) >= name
	})
	if i < len(pairs)/2 && q.symbolAt(pairs[2*i]) == name {
		return q.symbolAt(pairs[2*i+1]), true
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
