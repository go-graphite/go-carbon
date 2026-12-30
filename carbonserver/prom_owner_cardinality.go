package carbonserver

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
	"google.golang.org/protobuf/encoding/protowire"
)

type promOwnerAccounting interface {
	ReadPromUserStats(context.Context, string) (prom.UserStats, error)
	ReadPromCardinality(context.Context, string, prom.CardinalityMode, func(prom.CardinalitySeries) error) error
}

type promOwnerSelectedAccounting interface {
	ReadPromCardinalityMatching(context.Context, string, prom.CardinalityMode, prom.CardinalitySelection, func(prom.CardinalitySeries) error) (int, error)
	ReadPromActiveLabelNames(context.Context, string, []*labels.Matcher, func(labels.Label) error) error
}

func (l *CarbonserverListener) SetPromOwnerAccounting(accounting promOwnerAccounting) {
	l.promOwnerAccounting = accounting
}

const (
	promNativeCardinalityPrefix     = "/prometheus/api/v1/cardinality/"
	promCardinalityMaxBytes         = 400 << 20
	promCardinalityFrontendMaxBytes = 100 << 20

	promCardinalityContentType  = "application/json"
	promCardinalityStreamHeader = "X-Mimir-Stream-Grpc-Response"
)

var errPromActiveResponseTooLarge = errors.New("response too large: try increasing the requested shard count")

func (l *CarbonserverListener) registerPromOwnerAccounting(mux *http.ServeMux) {
	mux.HandleFunc("/api/v1/user_stats", l.promNativeUserStats)
	cardinality := l.withPromWriteTimeout(l.promNativeCardinality)
	for _, operation := range []string{"label_names", "label_values", "active_series", "active_native_histogram_metrics"} {
		mux.HandleFunc(promNativeCardinalityPrefix+operation, cardinality)
	}
}

// Only the native routes use Mimir's tenant and error framing. The backend
// protocol has its own existing header contract.
func promOwnerTenant(w http.ResponseWriter, r *http.Request) (string, bool) {
	values := r.Header.Values("X-Scope-OrgID")
	if len(values) > 1 {
		http.Error(w, "multiple org IDs present", http.StatusUnauthorized)
		return "", false
	}
	tenant := r.Header.Get("X-Scope-OrgID")
	unique := make(map[string]struct{})
	for id := range strings.SplitSeq(tenant, "|") {
		switch {
		case id == "":
			continue
		case id == "." || id == "..":
			http.Error(w, "tenant ID is '.' or '..'", http.StatusUnauthorized)
			return "", false
		case len(id) > 150:
			http.Error(w, "tenant ID is too long: max 150 characters", http.StatusUnauthorized)
			return "", false
		}
		for i := range len(id) {
			c := id[i]
			if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || strings.ContainsRune("!-_.*'()", rune(c))) {
				http.Error(w, fmt.Sprintf("tenant ID '%s' contains unsupported character '%c'", id, c), http.StatusUnauthorized)
				return "", false
			}
		}
		unique[id] = struct{}{}
	}
	switch len(unique) {
	case 0:
		http.Error(w, "no org id", http.StatusUnauthorized)
	case 1:
		for id := range unique {
			return id, true
		}
	default:
		http.Error(w, fmt.Sprintf("too many tenant IDs present in the request. max: 1 actual: %d", len(unique)), http.StatusUnprocessableEntity)
	}
	return "", false
}

type promCardinalityRequest struct {
	mode       prom.CardinalityMode
	matchers   []*labels.Matcher
	names      map[string]int
	limit      int
	active     bool
	histograms bool
	values     bool
	shardIndex uint64
	shardCount uint64
}

func parsePromCardinalityRequest(operation string, form url.Values) (promCardinalityRequest, error) {
	req := promCardinalityRequest{mode: prom.CardinalityInMemory, limit: 20}
	req.histograms = operation == "active_native_histogram_metrics"
	req.active = operation == "active_series" || req.histograms
	req.values = operation == "label_values"
	if req.values {
		names := form["label_names[]"]
		if len(names) == 0 {
			return req, errors.New("'label_names[]' param is required")
		}
		req.names = make(map[string]int, len(names))
		for _, name := range names {
			if !model.UTF8Validation.IsValidLabelName(name) {
				return req, fmt.Errorf("invalid 'label_names' param '%s'", name)
			}
			req.names[name]++
		}
	}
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

func (r *promCardinalityRequest) parseShard() error {
	for i, m := range r.matchers {
		if m.Name != "__query_shard__" || m.Type != labels.MatchEqual {
			continue
		}
		left, right, found := strings.Cut(m.Value, "_of_")
		index, indexErr := strconv.ParseUint(left, 10, 64)
		count, countErr := strconv.ParseUint(right, 10, 64)
		if !found || strings.Contains(right, "_") || indexErr != nil || countErr != nil || index == 0 || index > count {
			detail := fmt.Sprintf("invalid shard ID: %q", m.Value)
			if found && !strings.Contains(right, "_") {
				if err := cmp.Or(indexErr, countErr); err != nil {
					detail += ": " + err.Error()
				}
			}
			return errors.New("rpc error: code = Internal desc = error listing active series: error removing shard matcher: " + detail)
		}
		r.matchers = slices.Delete(r.matchers, i, i+1)
		r.shardIndex, r.shardCount = index-1, count
		break
	}
	return nil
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

type promActiveSeries struct {
	Data []labels.Labels `json:"data"`
}

func (l *CarbonserverListener) promNativeCardinality(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	tenant, ok := promOwnerTenant(w, r)
	if !ok {
		return
	}
	operation := strings.TrimPrefix(r.URL.Path, promNativeCardinalityPrefix)
	labelEndpoint := operation == "label_names" || operation == "label_values"
	badForm := func(err error) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		writePromOwnerJSON(w, struct {
			Status string `json:"status"`
			Kind   string `json:"errorType"`
			Error  string `json:"error"`
		}{"error", "bad_data", err.Error()}, false)
	}
	if err := r.ParseForm(); err != nil {
		badForm(err)
		return
	}
	req, err := parsePromCardinalityRequest(operation, r.Form)
	if err != nil {
		if labelEndpoint {
			badForm(err)
		} else {
			http.Error(w, err.Error(), http.StatusBadRequest)
		}
		return
	}
	if n := len(r.Form["label_names[]"]); req.values && n > 100 {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = fmt.Fprintf(w, "label values cardinality request label names limit (limit: 100 actual: %d) exceeded", n)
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
		maxBytes: promCardinalityMaxBytes,
	}
	if req.active {
		if shardErr := ret.req.parseShard(); shardErr != nil {
			// A malformed shard is rejected by an ingester with this
			// tenant's TSDB, including when its resident series are idle.
			if err := l.promOwnerAccounting.ReadPromCardinality(ctx, tenant, prom.CardinalityInMemory, func(prom.CardinalitySeries) error {
				return shardErr
			}); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			writePromOwnerJSON(w, ret.body(), true)
			return
		}
		if len(ret.req.matchers) == 0 {
			writePromOwnerJSON(w, ret.body(), true)
			return
		}
	}
	activeNames := operation == "label_names" && req.mode == prom.CardinalityActive && len(ret.req.matchers) != 0
	selected, indexed := l.promOwnerAccounting.(promOwnerSelectedAccounting)
	switch {
	case indexed && activeNames:
		err = selected.ReadPromActiveLabelNames(ctx, tenant, ret.req.matchers, func(pair labels.Label) error {
			return ret.addLabel(pair, 1)
		})
	case indexed:
		selection := prom.CardinalitySelection{
			Matchers: ret.req.matchers, ShardIndex: ret.req.shardIndex, ShardCount: ret.req.shardCount,
			Total: req.values, Histograms: req.histograms,
		}
		ret.req.matchers, ret.req.shardCount = nil, 0
		ret.total, err = selected.ReadPromCardinalityMatching(ctx, tenant, req.mode, selection, ret.add)
	default:
		if activeNames {
			req.mode = prom.CardinalityCombined
			ret.pairs = make(map[labels.Label]uint8)
		}
		err = l.promOwnerAccounting.ReadPromCardinality(ctx, tenant, req.mode, ret.add)
	}
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, errPromActiveResponseTooLarge) {
			status = http.StatusRequestEntityTooLarge
		}
		http.Error(w, err.Error(), status)
		return
	}
	writePromOwnerJSON(w, ret.body(), req.active)
}

type promCardinalityResponse struct {
	req        promCardinalityRequest
	total      int
	labels     map[string]map[string]int
	pairs      map[labels.Label]uint8
	active     []labels.Labels
	histograms map[string]promBucketCardinality
	maxBytes   int
	size       int
	scratch    []byte
}

const (
	promLabelSelected uint8 = 1 << iota
	promLabelActive
)

func (r *promCardinalityResponse) add(row prom.CardinalitySeries) error {
	r.total++
	if row.Compacted {
		return nil
	}
	matches := true
	for _, m := range r.req.matchers {
		if !m.Matches(row.Labels.Get(m.Name)) {
			matches = false
			break
		}
	}
	if r.pairs != nil {
		var flags uint8
		if matches {
			flags |= promLabelSelected
		}
		if row.Active {
			flags |= promLabelActive
		}
		if flags != 0 {
			return row.Labels.Validate(func(label labels.Label) error {
				before := r.pairs[label]
				after := before | flags
				r.pairs[label] = after
				if before != after && after == promLabelSelected|promLabelActive {
					return r.addLabel(label, 1)
				}
				return nil
			})
		}
		return nil
	}
	if !matches {
		return nil
	}
	if r.req.active {
		if r.req.shardCount != 0 && labels.StableHash(row.Labels)%r.req.shardCount != r.req.shardIndex {
			return nil
		}
		if r.req.histograms && row.HistogramBuckets == nil {
			return nil
		}
		r.scratch = row.Labels.Bytes(r.scratch)
		r.size += len(r.scratch)
		if r.size > r.maxBytes {
			return errPromActiveResponseTooLarge
		}
		if !r.req.histograms {
			r.active = append(r.active, row.Labels)
		} else {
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
	return row.Labels.Validate(func(label labels.Label) error {
		count := 1
		if r.req.values {
			count = r.req.names[label.Name]
		}
		if count != 0 {
			return r.addLabel(label, count)
		}
		return nil
	})
}

func (r *promCardinalityResponse) addLabel(label labels.Label, count int) error {
	values := r.labels[label.Name]
	if values == nil {
		values = make(map[string]int)
		r.labels[label.Name] = values
		r.size += len(label.Name)
	}
	if !r.req.values && values[label.Value] == 0 {
		r.size += len(label.Value)
		if r.size > r.maxBytes {
			return fmt.Errorf("size of distinct label names and values is greater than %d bytes", r.maxBytes)
		}
	}
	values[label.Value] += count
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
		slices.SortFunc(r.active, labels.Compare)
		return promActiveSeries{Data: r.active}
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
	var raw []byte
	var err error
	if series, ok := v.(promActiveSeries); ok {
		raw, err = marshalPromActiveSeries(series.Data)
	} else {
		raw, err = json.Marshal(v)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if active && rejectOversizePromCardinalityResponse(w, len(raw)) {
		return
	}
	w.Header().Set("Content-Type", promCardinalityContentType)
	if active {
		w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
		w.Header().Set(promCardinalityStreamHeader, "true")
	}
	_, _ = w.Write(raw)
}

// Mimir's querier checks the complete protobuf HTTP response before sending
// it to the frontend. The distributor's separate limit applies earlier, while
// collecting the series.
func rejectOversizePromCardinalityResponse(w http.ResponseWriter, bodySize int) bool {
	size := protowire.SizeTag(1) + protowire.SizeVarint(http.StatusOK) +
		protowire.SizeTag(3) + protowire.SizeBytes(bodySize)
	for _, header := range [...]struct{ name, value string }{
		{"Content-Type", promCardinalityContentType},
		{"Content-Length", strconv.Itoa(bodySize)},
		{promCardinalityStreamHeader, "true"},
	} {
		headerSize := protowire.SizeTag(1) + protowire.SizeBytes(len(header.name)) +
			protowire.SizeTag(2) + protowire.SizeBytes(len(header.value))
		size += protowire.SizeTag(2) + protowire.SizeBytes(headerSize)
	}
	if size < promCardinalityFrontendMaxBytes {
		return false
	}
	w.WriteHeader(http.StatusRequestEntityTooLarge)
	_, _ = fmt.Fprintf(w, "response larger than the max message size (%d vs %d)", size, promCardinalityFrontendMaxBytes)
	return true
}

func marshalPromActiveSeries(rows []labels.Labels) ([]byte, error) {
	var out bytes.Buffer
	out.WriteString(`{"data":[`)
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	for i, row := range rows {
		if i != 0 {
			out.WriteByte(',')
		}
		out.WriteByte('{')
		first := true
		if err := row.Validate(func(pair labels.Label) error {
			if !first {
				out.WriteByte(',')
			}
			first = false
			if err := writePromActiveJSONString(&out, encoder, pair.Name); err != nil {
				return err
			}
			out.WriteByte(':')
			return writePromActiveJSONString(&out, encoder, pair.Value)
		}); err != nil {
			return nil, err
		}
		out.WriteByte('}')
	}
	out.WriteString("]}")
	return out.Bytes(), nil
}

func writePromActiveJSONString(out *bytes.Buffer, encoder *json.Encoder, value string) error {
	for i := range len(value) {
		c := value[i]
		if c == '"' || c == '\\' || c < ' ' || c >= 0x80 {
			if err := encoder.Encode(value); err != nil {
				return err
			}
			out.Truncate(out.Len() - 1) // Encoder's trailing newline.
			return nil
		}
	}
	out.WriteByte('"')
	out.WriteString(value)
	out.WriteByte('"')
	return nil
}
