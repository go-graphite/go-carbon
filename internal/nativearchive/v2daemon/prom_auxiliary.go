package v2daemon

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
)

const (
	promMetadataTTL   = 10 * time.Minute
	promMetadataSweep = 5 * time.Minute
	promMetadataBytes = 16 << 20
)

type promAuxiliary struct {
	tenants    map[string]*promAuxTenant
	capacity   int
	recovering bool
}

type promAuxTenant struct {
	metadata map[string]map[publicprom.MetricMetadata]promMetadataSeen
	bytes    int
	swept    int64

	exemplars []promExemplar
	next      int
	latest    map[string]int
}

type promMetadataSeen struct {
	arrival int64
	live    bool
}

type promExemplar struct {
	name   string
	labels []publicprom.Label
	value  publicprom.Exemplar
}

func (a *promAuxiliary) apply(tenant string, batch publicprom.AuxiliaryBatch, arrival int64) error {
	if batch.Empty() {
		return nil
	}
	t := a.tenants[tenant]
	if t == nil {
		t = &promAuxTenant{metadata: make(map[string]map[publicprom.MetricMetadata]promMetadataSeen)}
		a.tenants[tenant] = t
	}
	sweep, expiry := metadataWindow(arrival)
	if sweep > t.swept {
		for name, variants := range t.metadata {
			for m, seen := range variants {
				if seen.arrival < expiry {
					delete(variants, m)
					t.bytes -= metadataSize(m)
				}
			}
			if len(variants) == 0 {
				delete(t.metadata, name)
			}
		}
		t.swept = sweep
	}
	for _, m := range batch.Metadata {
		variants := t.metadata[m.MetricFamilyName]
		seen, found := variants[m]
		if !found {
			size := metadataSize(m)
			if t.bytes+size > promMetadataBytes {
				continue
			}
			t.bytes += size
		}
		if variants == nil {
			if t.metadata == nil {
				t.metadata = make(map[string]map[publicprom.MetricMetadata]promMetadataSeen)
			}
			variants = make(map[publicprom.MetricMetadata]promMetadataSeen)
			t.metadata[m.MetricFamilyName] = variants
		}
		variants[m] = promMetadataSeen{max(seen.arrival, arrival), !a.recovering}
	}
	if a.capacity == 0 || len(batch.Series) == 0 {
		return nil
	}
	if t.latest == nil {
		t.latest = make(map[string]int)
	}
	var rejected error
	for _, series := range batch.Series {
		name := auxiliarySeriesName(tenant, series.Labels)
		ooo := 0
		for _, ex := range series.Exemplars {
			if i, ok := t.latest[name]; ok {
				last := t.exemplars[i].value
				if ex.Timestamp == last.Timestamp && ex.Value == last.Value && slices.Equal(ex.Labels, last.Labels) {
					continue
				}
				if compareExemplar(ex, last) < 0 {
					ooo++
					if ooo == len(series.Exemplars) && rejected == nil {
						rejected = fmt.Errorf("err: out of order exemplar. timestamp=%s, series=%s, exemplar=%s",
							time.UnixMilli(ex.Timestamp).UTC().Format(time.RFC3339Nano),
							auxiliaryModelLabels(series.Labels), auxiliaryModelLabels(ex.Labels))
					}
					continue
				}
			}
			record := promExemplar{name: name, labels: series.Labels, value: ex}
			if len(t.exemplars) < a.capacity {
				t.exemplars = append(t.exemplars, record)
			} else {
				old := t.exemplars[t.next]
				if t.latest[old.name] == t.next {
					delete(t.latest, old.name)
				}
				t.exemplars[t.next] = record
			}
			t.latest[name] = t.next
			t.next = (t.next + 1) % a.capacity
		}
	}
	return rejected
}

func compareExemplar(a, b publicprom.Exemplar) int {
	return cmp.Or(cmp.Compare(a.Timestamp, b.Timestamp), cmp.Compare(a.Value, b.Value),
		slices.CompareFunc(a.Labels, b.Labels, func(a, b publicprom.Label) int {
			return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Value, b.Value))
		}))
}

func metadataWindow(now int64) (sweep, expiry int64) {
	sweep = now - now%promMetadataSweep.Milliseconds()
	return sweep, sweep - promMetadataTTL.Milliseconds()
}

func metadataSize(m publicprom.MetricMetadata) int {
	return 128 + len(m.MetricFamilyName) + len(m.Help) + len(m.Unit)
}

func auxiliarySeriesName(tenant string, ls []publicprom.Label) string {
	name := ""
	converted := make([]prom.Label, 0, len(ls))
	for _, l := range ls {
		converted = append(converted, prom.Label{Name: l.Name, Value: l.Value})
		if l.Name == prom.NameLabel {
			name = l.Value
		}
	}
	return string(prom.AppendValidatedName(nil, tenant, name, converted))
}

func auxiliaryModelLabels(ls []publicprom.Label) labels.Labels {
	builder := labels.NewScratchBuilder(len(ls))
	for _, l := range ls {
		builder.Add(l.Name, l.Value)
	}
	builder.Sort()
	return builder.Labels()
}

func (p *PrometheusStore) ReadPromAuxiliary(ctx context.Context, req publicprom.AuxiliaryRequest, metadata bool) (out publicprom.AuxiliaryBatch, err error) {
	p.auxMu.RLock()
	defer p.auxMu.RUnlock()
	tenant := p.aux.tenants[req.Tenant]
	if tenant == nil {
		return out, nil
	}
	if metadata {
		out.Metadata, err = tenant.readMetadata(ctx, req, false)
		return out, err
	}

	matchers := make([][]*labels.Matcher, len(req.Matchers))
	for i, group := range req.Matchers {
		for _, matcher := range group {
			m, err := matcher.Compile()
			if err != nil {
				return out, err
			}
			matchers[i] = append(matchers[i], m)
		}
	}
	matched := make(map[string]int)
	first := 0
	if len(tenant.exemplars) == p.aux.capacity {
		first = tenant.next
	}
	for i := range tenant.exemplars {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		entry := tenant.exemplars[(first+i)%len(tenant.exemplars)]
		if entry.value.Timestamp < req.Start || entry.value.Timestamp > req.End {
			continue
		}
		index, ok := matched[entry.name]
		if !ok {
			index = -1
			ls := auxiliaryModelLabels(entry.labels)
			for _, group := range matchers {
				if !slices.ContainsFunc(group, func(m *labels.Matcher) bool { return !m.Matches(ls.Get(m.Name)) }) {
					index = len(out.Series)
					out.Series = append(out.Series, publicprom.ExemplarSeries{Labels: entry.labels})
					break
				}
			}
			matched[entry.name] = index
		}
		if index >= 0 {
			row := &out.Series[index]
			row.Exemplars = append(row.Exemplars, entry.value)
		}
	}
	slices.SortFunc(out.Series, func(a, b publicprom.ExemplarSeries) int {
		return labels.Compare(auxiliaryModelLabels(a.Labels), auxiliaryModelLabels(b.Labels))
	})
	return out, nil
}

// ReadPromNativeMetadata follows the public ingester's process-local metadata
// view. The auxiliary wire endpoint can still read retained checkpoint data.
func (p *PrometheusStore) ReadPromNativeMetadata(ctx context.Context, req publicprom.AuxiliaryRequest) ([]publicprom.MetricMetadata, error) {
	p.auxMu.RLock()
	defer p.auxMu.RUnlock()
	tenant := p.aux.tenants[req.Tenant]
	if tenant == nil {
		return nil, nil
	}
	return tenant.readMetadata(ctx, req, true)
}

func (tenant *promAuxTenant) readMetadata(ctx context.Context, req publicprom.AuxiliaryRequest, liveOnly bool) ([]publicprom.MetricMetadata, error) {
	var out []publicprom.MetricMetadata
	_, expiry := metadataWindow(time.Now().UnixMilli())
	names := []string{req.Metric}
	if req.Metric == "" {
		names = slices.Sorted(maps.Keys(tenant.metadata))
	}
	metrics := 0
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if req.Limit >= 0 && metrics >= int(req.Limit) {
			break
		}
		var variants []publicprom.MetricMetadata
		for m, seen := range tenant.metadata[name] {
			if seen.arrival >= expiry && (!liveOnly || seen.live) {
				variants = append(variants, m)
			}
		}
		if len(variants) == 0 {
			continue
		}
		slices.SortFunc(variants, func(a, b publicprom.MetricMetadata) int {
			return cmp.Or(cmp.Compare(publicprom.MetadataTypeName(a.Type), publicprom.MetadataTypeName(b.Type)),
				cmp.Compare(a.Help, b.Help), cmp.Compare(a.Unit, b.Unit), cmp.Compare(a.Type, b.Type))
		})
		if req.LimitPerMetric > 0 && len(variants) > int(req.LimitPerMetric) {
			variants = variants[:req.LimitPerMetric]
		}
		out = append(out, variants...)
		metrics++
	}
	return out, nil
}

func (p *PrometheusStore) admitExemplarSeries(tenant string, series []publicprom.ExemplarSeries, rejected error) ([]publicprom.ExemplarSeries, error) {
	out := series[:0]
	for _, ts := range series {
		name := auxiliarySeriesName(tenant, ts.Labels)
		key := p.latest.encode(name)
		if _, exists := p.latest.points[string(key)]; exists {
			out = append(out, ts)
		} else if rejected == nil {
			e := ts.Exemplars[0]
			rejected = fmt.Errorf("the exemplar has been rejected because the related series has not been ingested yet (err-mimir-exemplar-series-missing). The affected exemplar is %s with timestamp %s for series %s",
				auxiliaryModelLabels(e.Labels), time.UnixMilli(e.Timestamp).UTC().Format(time.RFC3339Nano), auxiliaryModelLabels(ts.Labels))
		}
	}
	return out, rejected
}

// Stage metadata limits against the committed cache and the other requests in
// this group. Only the staged metadata goes into the journal.
type promMetadataAdmission map[string]map[string]map[publicprom.MetricMetadata]struct{}

func (a *promMetadataAdmission) admit(current *promAuxTenant, tenant string, batch []publicprom.MetricMetadata, arrival int64, limits prom.WriteLimits) []publicprom.MetricMetadata {
	if *a == nil {
		*a = make(promMetadataAdmission)
	}
	metrics := (*a)[tenant]
	if metrics == nil {
		metrics = make(map[string]map[publicprom.MetricMetadata]struct{})
		(*a)[tenant] = metrics
		if current != nil {
			sweep, expiry := metadataWindow(arrival)
			for metric, variants := range current.metadata {
				for m, seen := range variants {
					if sweep <= current.swept || seen.arrival >= expiry {
						if metrics[metric] == nil {
							metrics[metric] = make(map[publicprom.MetricMetadata]struct{})
						}
						metrics[metric][m] = struct{}{}
					}
				}
			}
		}
	}
	out := batch[:0]
	for _, m := range batch {
		variants := metrics[m.MetricFamilyName]
		if variants == nil {
			if limits.MaxMetadataPerUser > 0 && len(metrics) >= limits.MaxMetadataPerUser {
				continue
			}
			variants = make(map[publicprom.MetricMetadata]struct{})
			metrics[m.MetricFamilyName] = variants
		}
		if limits.MaxMetadataPerMetric > 0 && len(variants) >= limits.MaxMetadataPerMetric {
			continue
		}
		variants[m] = struct{}{}
		out = append(out, m)
	}
	return out
}
