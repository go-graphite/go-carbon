package v2daemon

import (
	"context"
	"time"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
)

func (p *PrometheusStore) ReadPromCardinalityMatching(ctx context.Context, tenant string, mode prom.CardinalityMode, selection prom.CardinalitySelection, visit func(prom.CardinalitySeries) error) (int, error) {
	entries, tokens, names, total, err := p.capturePromCardinalityMatching(ctx, tenant, mode, selection)
	if err != nil {
		return 0, err
	}
	builder := labels.NewScratchBuilder(16)
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if entry.ref == 0 {
			// A rejected append can create an identity with no point ref.
			if err := visitPromCardinality(ctx, []promCardinalityEntry{entry}, names, visit); err != nil {
				return 0, err
			}
			continue
		}
		builder.Reset()
		for pair := range promCardinalityPairs(entry.key, tokens) {
			builder.Add(pair.Name, pair.Value)
		}
		builder.Sort()
		entry.row.Labels = builder.Labels()
		if err := visit(entry.row); err != nil {
			return 0, err
		}
	}
	return total, nil
}

func (p *PrometheusStore) capturePromCardinalityMatching(ctx context.Context, tenant string, mode prom.CardinalityMode, selection prom.CardinalitySelection) ([]promCardinalityEntry, []promCardinalityToken, []string, int, error) {
	unlock, err := p.lockPromCardinality(ctx)
	if err != nil {
		return nil, nil, nil, 0, err
	}
	defer unlock()
	c := &p.cardinality
	if p.accountingFailed || c.err != nil {
		return nil, nil, nil, 0, errPromAccountingUnavailable
	}
	head := p.heads[tenant]
	t := c.tenants[tenant]
	cutoff := time.Now().Add(-p.activityTimeout).UnixMilli()
	total := 0
	if selection.Total {
		if mode == prom.CardinalityActive {
			total, err = activePromTotal(ctx, p.latest.receipts[tenant], cutoff)
			if err != nil {
				return nil, nil, nil, 0, err
			}
			// A rejected append can leave an empty posting for a former
			// resident whose previous receipt is still on record.
			if head != nil {
				for key, state := range head.exceptions {
					if state.kind == promHeadEmpty && activePromReceipt(p.latest.points[key], cutoff) {
						total--
					}
				}
			}
		} else if mode == prom.CardinalityInMemory {
			total, err = p.promHeadResident(ctx, tenant, t)
			if err != nil {
				return nil, nil, nil, 0, err
			}
		}
	}
	var entries []promCardinalityEntry
	if mode == prom.CardinalityInMemory {
		if err := p.visitMatchingEmptyPromHead(ctx, tenant, selection.Matchers, func(key string, _ []promwire.Label) {
			entries = append(entries, promCardinalityEntry{key: key})
		}); err != nil {
			return nil, nil, nil, 0, err
		}
	}
	if t == nil {
		return entries, c.tokens, p.latest.names, total, ctx.Err()
	}
	candidates, err := t.candidates(ctx, selection.Matchers, selection.ShardIndex, selection.ShardCount)
	if err != nil {
		return nil, nil, nil, 0, err
	}
	for candidates.Next() {
		if err := ctx.Err(); err != nil {
			return nil, nil, nil, 0, err
		}
		ref := candidates.At() - 1
		if selection.ShardCount != 0 && c.hashes[ref]%selection.ShardCount != selection.ShardIndex {
			continue
		}
		key := p.latest.keys[ref]
		point := p.latest.points[key]
		if !p.promHeadContains(tenant, key, point.Timestamp) {
			continue
		}
		entry := promCardinalityEntry{key: key, ref: point.ref}
		if mode == prom.CardinalityActive {
			if !activePromReceipt(point, cutoff) || (head != nil && head.exceptions[key].kind == promHeadEmpty) {
				continue
			}
			entry.row.Active = true
			entry.row.HistogramBuckets = activityHistogramBuckets(p.latest.histograms[key])
			if selection.Histograms && entry.row.HistogramBuckets == nil {
				continue
			}
		}
		entries = append(entries, entry)
	}
	return entries, c.tokens, p.latest.names, total, candidates.Err()
}

func activePromReceipt(point promLatestPoint, cutoff int64) bool {
	return point.receipt != nil && point.receipt.at >= cutoff
}

// A selected label value is visible in the active label-names response if
// any resident active series carries the pair, even outside the selector.
func (p *PrometheusStore) ReadPromActiveLabelNames(ctx context.Context, tenant string, matchers []*labels.Matcher, visit func(labels.Label) error) error {
	pairs, err := p.promActiveLabelNames(ctx, tenant, matchers)
	if err != nil {
		return err
	}
	for _, pair := range pairs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(pair); err != nil {
			return err
		}
	}
	return nil
}

func (p *PrometheusStore) promActiveLabelNames(ctx context.Context, tenant string, matchers []*labels.Matcher) ([]labels.Label, error) {
	unlock, err := p.lockPromCardinality(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()
	c := &p.cardinality
	if p.accountingFailed || c.err != nil {
		return nil, errPromAccountingUnavailable
	}
	t := c.tenants[tenant]
	if t == nil || len(p.latest.receipts[tenant]) == 0 {
		return nil, ctx.Err()
	}
	cutoff := time.Now().Add(-p.activityTimeout).UnixMilli()
	head := p.heads[tenant]
	active := func(key string, point promLatestPoint) bool {
		return activePromReceipt(point, cutoff) && (head == nil || head.exceptions[key].kind != promHeadEmpty)
	}
	candidates, err := t.candidates(ctx, matchers, 0, 0)
	if err != nil {
		return nil, err
	}
	selected := make(map[labels.Label]bool)
	for candidates.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		key := p.latest.keys[candidates.At()-1]
		point := p.latest.points[key]
		if !p.promHeadContains(tenant, key, point.Timestamp) {
			continue
		}
		isActive := active(key, point)
		for pair := range promCardinalityPairs(key, c.tokens) {
			if !selected[pair] {
				selected[pair] = isActive
			}
		}
	}
	if err := candidates.Err(); err != nil {
		return nil, err
	}
	if err := p.visitMatchingEmptyPromHead(ctx, tenant, matchers, func(_ string, ls []promwire.Label) {
		for _, pair := range ls {
			label := labels.Label{Name: pair.Name, Value: pair.Value}
			if !selected[label] {
				selected[label] = false
			}
		}
	}); err != nil {
		return nil, err
	}
	var result []labels.Label
	for pair, isActive := range selected {
		if !isActive {
			for _, ref := range t.pairs[pair.Name][pair.Value] {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				key := p.latest.keys[ref-1]
				point := p.latest.points[key]
				if active(key, point) && p.promHeadContains(tenant, key, point.Timestamp) {
					isActive = true
					break
				}
			}
		}
		if isActive {
			result = append(result, pair)
		}
	}
	return result, ctx.Err()
}

// An empty census entry can predate the first point, so it has no ref in
// latest.points. These sparse exceptions are still visible to resident reads.
func (p *PrometheusStore) visitMatchingEmptyPromHead(ctx context.Context, tenant string, matchers []*labels.Matcher, visit func(string, []promwire.Label)) error {
	var name []byte
	var ls []promwire.Label
	var err error
	p.visitEmptyPromHead(tenant, func(key string) {
		if err != nil {
			return
		}
		if err = ctx.Err(); err != nil {
			return
		}
		name, err = activitySeriesName(key, p.latest.names, name)
		if err != nil {
			return
		}
		_, ls, err = promwire.ParseInto(string(name), ls)
		if err != nil {
			return
		}
		for _, m := range matchers {
			value := ""
			for _, label := range ls {
				if label.Name == m.Name {
					value = label.Value
					break
				}
			}
			if !m.Matches(value) {
				return
			}
		}
		visit(key, ls)
	})
	return err
}
