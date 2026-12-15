package carbonserver

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"

	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
)

type promOwnerAccounting interface {
	ReadPromUserStats(context.Context, string) (prom.UserStats, error)
	ReadPromCardinality(context.Context, string, prom.CardinalityMode, func(prom.CardinalitySeries) error) error
}

func (l *CarbonserverListener) SetPromOwnerAccounting(accounting promOwnerAccounting) {
	l.promOwnerAccounting = accounting
}

const promNativeCardinalityPrefix = "/prometheus/api/v1/cardinality/"

func (l *CarbonserverListener) registerPromOwnerAccounting(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/user_stats", l.promNativeUserStats)
	for _, operation := range []string{"label_names", "label_values", "active_series", "active_native_histogram_metrics"} {
		for _, method := range []string{"GET ", "POST "} {
			mux.HandleFunc(method+promNativeCardinalityPrefix+operation, l.promNativeCardinality)
		}
	}
}

type promCardinalityRequest struct {
	mode       prom.CardinalityMode
	matchers   []*labels.Matcher
	names      []string
	limit      int
	active     bool
	histograms bool
	values     bool
}

func parsePromCardinalityRequest(operation string, form url.Values) (promCardinalityRequest, error) {
	req := promCardinalityRequest{mode: prom.CardinalityInMemory, limit: 20}
	req.histograms = operation == "active_native_histogram_metrics"
	req.active = operation == "active_series" || req.histograms
	req.values = operation == "label_values"
	selectors := form["selector"]
	switch {
	case len(selectors) > 1:
		return req, errors.New("multiple 'selector' params are not allowed")
	case len(selectors) == 1:
		var err error
		req.matchers, err = parser.NewParser(parser.Options{}).ParseMetricSelector(selectors[0])
		if err != nil {
			return req, fmt.Errorf("failed to parse selector: %w", err)
		}
	case req.active:
		return req, errors.New("missing 'selector' parameter")
	}
	if req.active {
		req.mode = prom.CardinalityActive
		return req, nil
	}
	if req.values {
		req.names = form["label_names[]"]
		if len(req.names) == 0 {
			return req, errors.New("'label_names[]' param is required")
		}
		for _, name := range req.names {
			if !model.UTF8Validation.IsValidLabelName(name) {
				return req, fmt.Errorf("invalid 'label_names' param '%s'", name)
			}
		}
	}
	if raw := form["limit"]; len(raw) != 0 {
		if len(raw) != 1 {
			return req, errors.New("multiple 'limit' params are not allowed")
		}
		limit, err := strconv.Atoi(raw[0])
		switch {
		case err != nil:
			return req, err
		case limit < 0:
			return req, errors.New("'limit' param cannot be less than '0'")
		case limit > 500:
			return req, errors.New("'limit' param cannot be greater than '500'")
		}
		req.limit = limit
	}
	if method := form["count_method"]; len(method) != 0 {
		switch prom.CardinalityMode(method[0]) {
		case prom.CardinalityInMemory, prom.CardinalityActive:
			req.mode = prom.CardinalityMode(method[0])
		default:
			return req, fmt.Errorf("invalid 'count_method' param '%s'. valid options are: [active,inmemory]", method[0])
		}
	}
	return req, nil
}

type promLabelNameCount struct {
	Name   string `json:"label_name"`
	Values int    `json:"label_values_count"`
}

type promLabelValueCount struct {
	Value  string `json:"label_value"`
	Series int    `json:"series_count"`
}

type promLabelCardinality struct {
	Name        string                `json:"label_name"`
	Values      int                   `json:"label_values_count"`
	Series      int                   `json:"series_count"`
	Cardinality []promLabelValueCount `json:"cardinality"`
}

type promBucketCardinality struct {
	Metric  string  `json:"metric"`
	Series  int     `json:"series_count"`
	Buckets int     `json:"bucket_count"`
	Average float64 `json:"avg_bucket_count"`
	Min     int     `json:"min_bucket_count"`
	Max     int     `json:"max_bucket_count"`
}

func (l *CarbonserverListener) promNativeCardinality(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	tenant, ok := promAuxiliaryTenant(w, r)
	if !ok {
		return
	}
	if err := r.ParseForm(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	req, err := parsePromCardinalityRequest(r.URL.Path[len(promNativeCardinalityPrefix):], r.Form)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	if l.requestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, l.requestTimeout)
		defer cancel()
	}
	ret := promCardinalityResponse{
		req: req, labels: make(map[string]map[string]int),
		active: make([]labels.Labels, 0), histograms: make(map[string]promBucketCardinality),
	}
	if req.values {
		for _, name := range req.names {
			ret.labels[name] = make(map[string]int)
		}
	}
	err = l.promOwnerAccounting.ReadPromCardinality(ctx, tenant, req.mode, ret.add)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writePromOwnerJSON(w, ret.body(), req.active)
}

type promCardinalityResponse struct {
	req        promCardinalityRequest
	total      int
	labels     map[string]map[string]int
	active     []labels.Labels
	histograms map[string]promBucketCardinality
}

func (r *promCardinalityResponse) add(row prom.CardinalitySeries) error {
	r.total++
	for _, m := range r.req.matchers {
		if !m.Matches(row.Labels.Get(m.Name)) {
			return nil
		}
	}
	if r.req.active {
		if !r.req.histograms {
			r.active = append(r.active, row.Labels)
		} else if row.HistogramBuckets != nil {
			name, count := row.Labels.Get(labels.MetricName), *row.HistogramBuckets
			entry := r.histograms[name]
			if entry.Series == 0 {
				entry.Metric, entry.Min = name, count
			}
			entry.Series++
			entry.Buckets += count
			entry.Min, entry.Max = min(entry.Min, count), max(entry.Max, count)
			r.histograms[name] = entry
		}
		return nil
	}
	row.Labels.Range(func(label labels.Label) {
		values := r.labels[label.Name]
		if values == nil {
			if r.req.values {
				return
			}
			values = make(map[string]int)
			r.labels[label.Name] = values
		}
		values[label.Value]++
	})
	return nil
}

func (r *promCardinalityResponse) body() any {
	switch {
	case r.req.histograms:
		rows := make([]promBucketCardinality, 0, len(r.histograms))
		for _, row := range r.histograms {
			row.Average = float64(row.Buckets) / float64(row.Series)
			rows = append(rows, row)
		}
		slices.SortFunc(rows, func(a, b promBucketCardinality) int { return cmp.Compare(a.Metric, b.Metric) })
		return struct {
			Data []promBucketCardinality `json:"data"`
		}{rows}
	case r.req.active:
		return struct {
			Data []labels.Labels `json:"data"`
		}{r.active}
	case r.req.values:
		return r.labelValueCounts()
	default:
		rows := make([]promLabelNameCount, 0, len(r.labels))
		total := 0
		for name, values := range r.labels {
			total += len(values)
			rows = append(rows, promLabelNameCount{Name: name, Values: len(values)})
		}
		slices.SortFunc(rows, func(a, b promLabelNameCount) int {
			return cmp.Or(cmp.Compare(b.Values, a.Values), cmp.Compare(a.Name, b.Name))
		})
		return struct {
			Values int                  `json:"label_values_count_total"`
			Names  int                  `json:"label_names_count"`
			Rows   []promLabelNameCount `json:"cardinality"`
		}{total, len(rows), rows[:min(r.req.limit, len(rows))]}
	}
}

func (r *promCardinalityResponse) labelValueCounts() any {
	rows := make([]promLabelCardinality, 0, len(r.labels))
	for name, values := range r.labels {
		if len(values) == 0 {
			continue
		}
		row := promLabelCardinality{Name: name, Values: len(values)}
		data := make([]promLabelValueCount, 0, len(values))
		for value, count := range values {
			row.Series += count
			data = append(data, promLabelValueCount{Value: value, Series: count})
		}
		slices.SortFunc(data, func(a, b promLabelValueCount) int {
			return cmp.Or(cmp.Compare(b.Series, a.Series), cmp.Compare(a.Value, b.Value))
		})
		row.Cardinality = data[:min(r.req.limit, len(data))]
		rows = append(rows, row)
	}
	slices.SortFunc(rows, func(a, b promLabelCardinality) int {
		return cmp.Or(cmp.Compare(b.Series, a.Series), cmp.Compare(a.Name, b.Name))
	})
	return struct {
		Total int                    `json:"series_count_total"`
		Rows  []promLabelCardinality `json:"labels"`
	}{r.total, rows}
}

func writePromOwnerJSON(w http.ResponseWriter, v any, active bool) {
	raw, err := json.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if active {
		w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
		w.Header().Set("X-Mimir-Stream-Grpc-Response", "true")
	}
	_, _ = w.Write(raw)
}
