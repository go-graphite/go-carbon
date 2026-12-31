package v2daemon

import (
	"encoding/binary"
	"fmt"
	"strings"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
)

type promSeriesLimitIndex struct {
	floor   int64
	total   int
	metrics map[string]int
}

func promMetricPrefix(name string) string {
	name, _, _ = strings.Cut(name, "#")
	// The metric and tenant are escaped in the first token.
	return name[:strings.LastIndexByte(name, '.')+1]
}

func promTenantPrefix(tenant string) string {
	return prom.TenantPrefix(tenant) + "."
}

// The checkpoint already contains all identities and their latest timestamp.
// Reuse those identities instead of retaining a second series set.
func (p *PrometheusStore) seriesLimitIndex(tenant string) *promSeriesLimitIndex {
	floor := p.promHeadFloor(tenant)
	if index := p.seriesLimits[tenant]; index != nil && index.floor == floor {
		return index
	}
	index := &promSeriesLimitIndex{floor: floor, metrics: make(map[string]int)}
	prefix := promTenantPrefix(tenant)
	for key, point := range p.latest.points {
		if !p.promHeadContains(tenant, key, point.Timestamp) {
			continue
		}
		id, _ := binary.Uvarint([]byte(key))
		if strings.HasPrefix(p.latest.names[id], prefix) {
			index.add(p.latest.names[id])
		}
	}
	p.visitEmptyPromHead(tenant, func(key string) {
		id, _ := binary.Uvarint([]byte(key))
		index.add(p.latest.names[id])
	})
	if p.seriesLimits == nil {
		p.seriesLimits = make(map[string]*promSeriesLimitIndex)
	}
	p.seriesLimits[tenant] = index
	return index
}

func (c *promSeriesLimitIndex) add(name string) {
	c.total++
	c.metrics[promMetricPrefix(name)]++
}

func (p *PrometheusStore) checkSeriesLimit(c *promSeriesLimitIndex, limits *prom.WriteLimits, tenant, name string) error {
	scope, limit := "", 0
	switch {
	case limits.MaxSeriesPerUser > 0 && c.total >= limits.MaxSeriesPerUser:
		scope, limit = "user", limits.MaxSeriesPerUser
	case limits.MaxSeriesPerMetric > 0 && c.metrics[promMetricPrefix(name)] >= limits.MaxSeriesPerMetric:
		scope, limit = "metric", limits.MaxSeriesPerMetric
	default:
		return nil
	}
	detail := fmt.Sprintf("per-%[1]s series limit of %[2]d exceeded (err-mimir-max-series-per-%[1]s). To adjust the related per-tenant limit, configure -ingester.max-global-series-per-%[1]s, or contact your service administrator.", scope, limit)
	if scope == "metric" {
		_, ls, _ := prom.Parse(name)
		detail += " This is for series " + prom.WriteLabelString(ls)
	}
	return &promIngesterError{fmt.Sprintf("send data to ingesters: failed pushing to ingester %s: user=%s: %s", p.ingesterID, tenant, detail) + " (sampled 1/10)"}
}

// Mark errors produced while appending a partially accepted request. They
// take precedence over errors from distributor validation.
type promIngesterError struct{ text string }

func (e *promIngesterError) Error() string      { return e.text }
func (e *promIngesterError) PromIngesterError() {}

func (req promRequest) writeRoute() prommetrics.WriteRoute {
	if req.otlp {
		return prommetrics.OTLP
	}
	return prommetrics.RemoteWrite
}

func promWriteSamples(req promRequest) int {
	count := 0
	for _, series := range req.batch {
		count += len(series.Data) + len(series.Samples)
	}
	return count
}

func promWriteItems(req promRequest) int {
	items := len(req.aux.Metadata) + promWriteSamples(req)
	for _, series := range req.aux.Series {
		items += len(series.Exemplars)
	}
	return items
}

func (p *PrometheusStore) writeLimits(tenant string) *prom.WriteLimits {
	snapshot := p.limits.Snapshot()
	if snapshot != p.limitSnapshot {
		// Inactive policies can leave the head growing without an index.
		clear(p.seriesLimits)
		for tenant := range p.rateBuckets {
			if !snapshot.ForTenant(tenant).RateLimited() {
				delete(p.rateBuckets, tenant)
			}
		}
		p.limitSnapshot = snapshot
	}
	return snapshot.ForTenant(tenant)
}

func (p *PrometheusStore) admitPromWrite(req promRequest, limits prom.WriteLimits) error {
	bucket := p.rateBuckets[req.tenant]
	if p.rateBuckets == nil {
		p.rateBuckets = make(map[string]prom.WriteBucket)
	}
	err := bucket.Allow(limits, req.now, promWriteItems(req))
	p.rateBuckets[req.tenant] = bucket
	return err
}
