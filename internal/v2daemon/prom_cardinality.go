package v2daemon

import (
	"cmp"
	"context"
	"slices"
	"time"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
)

type promCardinalityEntry struct {
	key string
	ref uint64
	row prom.CardinalitySeries
}

func (p *PrometheusStore) capturePromCardinality(ctx context.Context, tenant string, mode prom.CardinalityMode) ([]promCardinalityEntry, []string, error) {
	p.accountingMu.RLock()
	defer p.accountingMu.RUnlock()
	if p.accountingFailed {
		return nil, nil, errPromAccountingUnavailable
	}
	prefix := promTenantPrefix(tenant)
	cutoff := time.Now().Add(-p.activityTimeout).UnixMilli()
	head := p.heads[tenant]
	var entries []promCardinalityEntry
	for key, point := range p.latest.points {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if !activityTenantKey(key, prefix, p.latest.names) {
			continue
		}
		resident := p.promHeadContains(tenant, key, point.Timestamp)
		empty := head != nil && head.exceptions[key].kind == promHeadEmpty
		active := !empty && point.receivedMS != 0 && point.receivedMS >= cutoff
		if (mode == prom.CardinalityActive && !active) || (mode != prom.CardinalityActive && !resident) {
			continue
		}
		var row prom.CardinalitySeries
		if mode != prom.CardinalityInMemory && active {
			row.Active = true
			// The receipt tracker can outlive the head posting. Only
			// active totals include these rows after a head cut.
			row.Compacted = !resident
			row.HistogramBuckets = activityHistogramBuckets(p.latest.histograms[key])
		}
		entries = append(entries, promCardinalityEntry{key: key, ref: point.ref, row: row})
	}
	if mode != prom.CardinalityActive {
		p.visitEmptyPromHead(tenant, func(key string) {
			entries = append(entries, promCardinalityEntry{key: key})
		})
	}
	return entries, p.latest.names, nil
}

func (p *PrometheusStore) ReadPromCardinality(ctx context.Context, tenant string, mode prom.CardinalityMode, visit func(prom.CardinalitySeries) error) error {
	entries, tokens, err := p.capturePromCardinality(ctx, tenant, mode)
	if err != nil {
		return err
	}
	slices.SortFunc(entries, func(a, b promCardinalityEntry) int {
		if n := cmp.Compare(a.ref, b.ref); n != 0 {
			return n
		}
		return cmp.Compare(a.key, b.key)
	})
	return visitPromCardinality(ctx, entries, tokens, visit)
}

func visitPromCardinality(ctx context.Context, entries []promCardinalityEntry, tokens []string, visit func(prom.CardinalitySeries) error) error {
	var name []byte
	var err error
	var ls []promwire.Label
	b := labels.NewScratchBuilder(16)
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		name, err = activitySeriesName(entry.key, tokens, name)
		if err != nil {
			return err
		}
		_, ls, err = promwire.ParseInto(string(name), ls)
		if err != nil {
			return err
		}
		b.Reset()
		for _, label := range ls {
			b.Add(label.Name, label.Value)
		}
		b.Sort()
		entry.row.Labels = b.Labels()
		if err := visit(entry.row); err != nil {
			return err
		}
	}
	return nil
}
