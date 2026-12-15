package v2daemon

import (
	"context"
	"encoding/binary"
	"errors"
	"iter"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/index"
)

// The accounting index is derived from latest.points under accountingMu.
// Each identity is indexed once, including identities recovered from a
// checkpoint. The head census still decides whether a ref is resident.
type promCardinalityIndex struct {
	tenants map[string]*promCardinalityTenant
	refs    []promCardinalityRef
	tokens  []promCardinalityToken
	builder labels.ScratchBuilder
	err     error
}

type promCardinalityRef struct {
	key  string
	hash uint64
}

type promCardinalityTenant struct {
	all    []storage.SeriesRef
	shards [128][]storage.SeriesRef
	pairs  map[string]map[string][]storage.SeriesRef

	// These are counts of the last receipt millisecond, not counts of
	// samples. An updated series moves from one receipt bucket to another.
	receipts map[int64]int
}

type promCardinalityToken struct {
	tenant *promCardinalityTenant // Only the first token carries a tenant.
	pairs  [2]labels.Label
}

func newPromCardinalityIndex() *promCardinalityIndex {
	return &promCardinalityIndex{
		tenants: make(map[string]*promCardinalityTenant),
		builder: labels.NewScratchBuilder(16),
	}
}

func (c *promCardinalityIndex) add(key string, ref storage.SeriesRef, names []string) {
	if c.err != nil {
		return
	}
	c.tokens = append(c.tokens, make([]promCardinalityToken, len(names)-len(c.tokens))...)
	c.builder.Reset()
	first, n := binary.Uvarint([]byte(key))
	token := &c.tokens[first]
	if token.tenant == nil {
		tenant, tokens, err := promwire.SplitName(names[first])
		if err != nil {
			c.err = err
			return
		}
		t := c.tenants[tenant]
		if t == nil {
			t = &promCardinalityTenant{
				pairs:    make(map[string]map[string][]storage.SeriesRef),
				receipts: make(map[int64]int),
			}
			c.tenants[tenant] = t
		}
		token.tenant = t
		i := 0
		for word := range tokens.Labels() {
			token.pairs[i], err = decodePromCardinalityToken(word)
			if err != nil {
				c.err = err
				return
			}
			i++
		}
	}
	t := token.tenant
	for _, pair := range token.pairs {
		if pair.Name != "" {
			c.addPair(t, pair, ref)
		}
	}
	for rest := key[n:]; rest != ""; {
		id, n := binary.Uvarint([]byte(rest))
		pair := &c.tokens[id].pairs[0]
		if pair.Name == "" {
			*pair, c.err = decodePromCardinalityToken(promwire.LabelToken(names[id]))
			if c.err != nil {
				return
			}
		}
		c.addPair(t, *pair, ref)
		rest = rest[n:]
	}
	c.builder.Sort()
	hash := labels.StableHash(c.builder.Labels())
	c.refs = append(c.refs, promCardinalityRef{key: key, hash: hash})
	t.all = append(t.all, ref)
	shard := hash % uint64(len(t.shards))
	t.shards[shard] = append(t.shards[shard], ref)
}

// Tokens for a published ref are immutable. A request can retain a slice
// of the dictionary after dropping the accounting read lock.
func promCardinalityPairs(key string, tokens []promCardinalityToken) iter.Seq[labels.Label] {
	return func(yield func(labels.Label) bool) {
		for key != "" {
			id, n := binary.Uvarint([]byte(key))
			for _, pair := range tokens[id].pairs {
				if pair.Name != "" && !yield(pair) {
					return
				}
			}
			key = key[n:]
		}
	}
}

func decodePromCardinalityToken(word promwire.LabelToken) (labels.Label, error) {
	pair, err := word.Decode()
	return labels.Label{Name: pair.Name, Value: pair.Value}, err
}

func (c *promCardinalityIndex) addPair(t *promCardinalityTenant, pair labels.Label, ref storage.SeriesRef) {
	values := t.pairs[pair.Name]
	if values == nil {
		values = make(map[string][]storage.SeriesRef)
		t.pairs[pair.Name] = values
	}
	values[pair.Value] = append(values[pair.Value], ref)
	c.builder.Add(pair.Name, pair.Value)
}

func (c *promCardinalityIndex) noteReceipt(key []byte, before, after int64) {
	if before == after || c.err != nil {
		return
	}
	id, _ := binary.Uvarint(key)
	counts := c.tokens[id].tenant.receipts
	if before != 0 {
		if counts[before] == 1 {
			delete(counts, before)
		} else {
			counts[before]--
		}
	}
	counts[after]++
}

func (t *promCardinalityTenant) activeTotal(ctx context.Context, cutoff int64) (int, error) {
	total := 0
	for received, count := range t.receipts {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if received >= cutoff {
			total += count
		}
	}
	return total, nil
}

func (t *promCardinalityTenant) candidates(ctx context.Context, matchers []*labels.Matcher, shard, shards uint64) (index.Postings, error) {
	// A power-of-two shard can be narrowed before materializing labels.
	// Other shard counts use the same stored hash at the ref lookup.
	var base index.Postings
	if shards > 1 && uint64(len(t.shards))%shards == 0 {
		var lists []index.Postings
		for i := shard; i < uint64(len(t.shards)); i += shards {
			lists = append(lists, index.NewListPostings(t.shards[i]))
		}
		base = index.Merge(ctx, lists...)
	}
	var positives, negatives []index.Postings
	if base != nil {
		positives = append(positives, base)
	}
	for _, m := range matchers {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		values := t.pairs[m.Name]
		if m.Type == labels.MatchEqual && m.Value != "" {
			refs := values[m.Value]
			if len(refs) == 0 {
				return index.EmptyPostings(), nil
			}
			positives = append(positives, index.NewListPostings(refs))
			continue
		}
		if m.Type == labels.MatchNotEqual && m.Value != "" {
			negatives = append(negatives, index.NewListPostings(values[m.Value]))
			continue
		}
		var lists []index.Postings
		missing := m.Matches("")
		if set := m.SetMatches(); len(set) != 0 && !missing && m.Type == labels.MatchRegexp {
			for _, value := range set {
				if refs := values[value]; len(refs) != 0 {
					lists = append(lists, index.NewListPostings(refs))
				}
			}
		} else {
			count := 0
			for value, refs := range values {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if m.Matches(value) != missing {
					lists = append(lists, index.NewListPostings(refs))
					count += len(refs)
				}
			}
			if !missing && count == len(t.all) {
				continue
			}
		}
		if missing {
			negatives = append(negatives, index.Merge(ctx, lists...))
		} else if len(lists) == 0 {
			return index.EmptyPostings(), nil
		} else {
			positives = append(positives, index.Merge(ctx, lists...))
		}
	}
	if len(positives) == 0 {
		positives = append(positives, index.NewListPostings(t.all))
	}
	matched := index.Intersect(positives...)
	if len(negatives) != 0 {
		matched = index.Without(matched, index.Merge(ctx, negatives...))
	}
	return matched, nil
}

var errPromAccountingUnavailable = errors.New("Prometheus intake accounting unavailable")
