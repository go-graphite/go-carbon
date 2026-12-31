package v2daemon

import (
	"context"
	"encoding/binary"
	"errors"
	"iter"
	"sync"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/index"
)

// The index consumes committed identity keys in ref order. Its lock is
// independent of accountingMu so decoding and indexing never hold up a commit.
type promCardinalityIndex struct {
	mu      sync.RWMutex
	tenants map[string]*promCardinalityTenant
	hashes  []uint64
	tokens  []promCardinalityToken
	builder labels.ScratchBuilder
	scratch labels.Labels
	err     error
}

type promCardinalityTenant struct {
	all    []storage.SeriesRef
	shards [128][]storage.SeriesRef
	pairs  map[string]map[string][]storage.SeriesRef
}

type promCardinalityToken struct {
	tenant *promCardinalityTenant // Only the first token carries a tenant.
	pairs  [2]labels.Label
}

// lockPromCardinality pins the selector index and the exact committed view
// it describes. Ahead of a read, only the previously unseen refs are built.
// Captured slice prefixes are immutable even while the commit loop appends.
func (p *PrometheusStore) lockPromCardinality(ctx context.Context) (func(), error) {
	c := &p.cardinality
	ready := func() bool {
		return len(c.hashes) == len(p.latest.keys) || c.err != nil || p.accountingFailed
	}
	c.mu.RLock()
	p.accountingMu.RLock()
	if ready() {
		return func() {
			p.accountingMu.RUnlock()
			c.mu.RUnlock()
		}, nil
	}
	p.accountingMu.RUnlock()
	c.mu.RUnlock()

	c.mu.Lock()
	for {
		p.accountingMu.RLock()
		if ready() {
			return func() {
				p.accountingMu.RUnlock()
				c.mu.Unlock()
			}, nil
		}
		keys, names := p.latest.keys, p.latest.names
		p.accountingMu.RUnlock()
		if err := c.extend(ctx, keys, names); err != nil {
			c.mu.Unlock()
			return nil, err
		}
	}
}

func (c *promCardinalityIndex) extend(ctx context.Context, keys, names []string) error {
	if c.tenants == nil {
		c.tenants = make(map[string]*promCardinalityTenant)
		c.builder = labels.NewScratchBuilder(16)
	}
	for i := len(c.hashes); i < len(keys); i++ {
		if i%256 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		c.add(keys[i], storage.SeriesRef(i+1), names)
		if c.err != nil {
			return nil // Expose the same accounting error to all readers.
		}
	}
	return nil
}

func (c *promCardinalityIndex) add(key string, ref storage.SeriesRef, names []string) {
	c.tokens = append(c.tokens, make([]promCardinalityToken, len(names)-len(c.tokens))...)
	c.builder.Reset()
	first, n := binary.Uvarint([]byte(key))
	if n <= 0 || first >= uint64(len(names)) {
		c.err = errors.New("invalid Prometheus series identity")
		return
	}
	token := &c.tokens[first]
	if token.tenant == nil {
		tenant, tokens, err := promwire.SplitName(names[first])
		if err != nil {
			c.err = err
			return
		}
		t := c.tenants[tenant]
		if t == nil {
			t = &promCardinalityTenant{pairs: make(map[string]map[string][]storage.SeriesRef)}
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
		if n <= 0 || id >= uint64(len(names)) {
			c.err = errors.New("invalid Prometheus series identity")
			return
		}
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
	c.builder.Overwrite(&c.scratch)
	hash := labels.StableHash(c.scratch)
	c.hashes = append(c.hashes, hash)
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

func activePromTotal(ctx context.Context, buckets map[int64]*promReceiptBucket, cutoff int64) (int, error) {
	total := 0
	for received, bucket := range buckets {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if received >= cutoff {
			total += bucket.count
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
		switch {
		case missing:
			negatives = append(negatives, index.Merge(ctx, lists...))
		case len(lists) == 0:
			return index.EmptyPostings(), nil
		default:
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
