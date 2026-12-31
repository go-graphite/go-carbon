package ruler

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/rules"

	"github.com/go-graphite/go-carbon/internal/promruler/rulesapi"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

const testTenant = "isolated"

func newTestEvaluator(t *testing.T, query, write http.Handler) *Evaluator {
	t.Helper()
	return newTestEvaluatorWithOptions(t, query, write, nil)
}

func newTestEvaluatorWithOptions(t *testing.T, query, write http.Handler, configure func(*Options)) *Evaluator {
	t.Helper()
	if query == nil {
		query = http.NotFoundHandler()
	}
	if write == nil {
		write = http.NotFoundHandler()
	}
	q, w := httptest.NewServer(query), httptest.NewServer(write)
	t.Cleanup(q.Close)
	t.Cleanup(w.Close)
	bucket, err := rulestore.OpenFilesystem(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bucket.Close() })
	opts := Options{
		Store: rulestore.Store{Bucket: bucket}, Tenant: testTenant,
		QueryURL: q.URL, WriteURL: w.URL, Timeout: time.Second,
		Interval: time.Minute, PollInterval: time.Minute, QueryOffset: time.Minute,
	}
	if configure != nil {
		configure(&opts)
	}
	e, err := New(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Close)
	e.runGroup = func(ctx context.Context, _ *worker) { <-ctx.Done() }
	return e
}

func put(t *testing.T, e *Evaluator, key rulestore.Key, group rulestore.Group) {
	t.Helper()
	if err := e.opts.Store.Put(t.Context(), key, group); err != nil {
		t.Fatal(err)
	}
}

func refresh(t *testing.T, e *Evaluator) {
	t.Helper()
	if err := e.Refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func find(t *testing.T, e *Evaluator, key rulestore.Key) *worker {
	t.Helper()
	for _, w := range e.groups {
		if !w.retired && w.namespace == key.Namespace && w.group.Name() == key.Group {
			return w
		}
	}
	t.Fatalf("group %v not loaded", key)
	return nil
}

func parsedWrite(t *testing.T, req *http.Request) prompb.WriteRequest {
	t.Helper()
	if req.Method != http.MethodPost || req.Header.Get(rulesapi.TenantHeader) != testTenant ||
		req.Header.Get("Content-Encoding") != "snappy" || req.Header.Get("X-Prometheus-Remote-Write-Version") != "0.1.0" {
		t.Errorf("unexpected remote write request: %s %v", req.Method, req.Header)
	}
	data, err := io.ReadAll(req.Body)
	if err != nil {
		t.Error(err)
		return prompb.WriteRequest{}
	}
	body, err := snappy.Decode(nil, data)
	if err != nil {
		t.Error(err)
		return prompb.WriteRequest{}
	}
	var out prompb.WriteRequest
	if err := out.Unmarshal(body); err != nil {
		t.Error(err)
	}
	return out
}

func TestPhaseAndOffset(t *testing.T) {
	e := newTestEvaluator(t, nil, nil)
	now := time.Unix(1786034515, 314_159_265).UTC()
	key := rulestore.Key{Tenant: testTenant, Namespace: "x/y", Group: "timing"}
	cfg := rulestore.Group{Interval: 69 * time.Second, Rules: []rulestore.Rule{{Record: "result", Expr: "time()"}}}
	put(t, e, key, cfg)
	refresh(t, e)
	w := find(t, e, key)
	if w.group.File() != "data-ruler/isolated/x%2Fy" || w.group.QueryOffset() != time.Minute {
		t.Fatalf("group=%s offset=%s", w.group.File(), w.group.QueryOffset())
	}
	phase := int64(labels.FromStrings("name", "timing", "file", "data-ruler/isolated/x%2Fy").Hash() % uint64(cfg.Interval))
	if slot := w.slot(now); slot.UnixNano()%int64(cfg.Interval) != phase || slot.After(now) ||
		!slot.Add(w.group.Interval()).After(now) {
		t.Fatalf("hashed phase: %s (%d)", slot, slot.UnixNano())
	}
	cfg.AlignEvaluationTimeOnInterval = true
	cfg.EvaluationDelay = 35 * time.Second
	put(t, e, key, cfg)
	refresh(t, e)
	w = find(t, e, key)
	slot := w.slot(now)
	if slot.UnixNano()%int64(cfg.Interval) != 0 || slot.After(now) || !slot.Add(cfg.Interval).After(now) {
		t.Fatalf("aligned phase: %s", slot)
	}
	if got := w.group.QueryOffset(); got != cfg.EvaluationDelay {
		t.Fatalf("legacy offset: %s", got)
	}
	cfg.QueryOffset = 10 * time.Second
	put(t, e, key, cfg)
	refresh(t, e)
	if got := find(t, e, key).group.QueryOffset(); got != cfg.QueryOffset {
		t.Fatalf("explicit offset: %s", got)
	}
}

func TestOrderedWritebackAndStaleness(t *testing.T) {
	tick := time.Unix(1786034515, 314_159_265).UTC()
	var mu sync.Mutex
	visible := make(map[string]prompb.Sample)
	var events []string
	query := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Header.Get(rulesapi.TenantHeader) != testTenant || r.Method != http.MethodPost {
			t.Errorf("query request %s %v", r.Method, r.Header)
		}
		got, err := time.Parse(time.RFC3339Nano, r.FormValue("time"))
		if err != nil || !got.Equal(tick.Add(-time.Minute)) {
			t.Errorf("bad query time: %s %v", got, err)
		}
		sampleTime := fmt.Sprintf("%d.%03d", got.Unix(), got.Nanosecond()/int(time.Millisecond))
		expr := r.FormValue("query")
		events = append(events, "query:"+expr)
		switch expr {
		case "source":
			if len(visible) != 0 {
				fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
				return
			}
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"scalar","result":[%s,"-0"]}}`, sampleTime)
		case "first":
			sample, ok := visible["first"]
			if !ok {
				t.Error("second rule queried before the first write was acknowledged")
			}
			switch math.Float64bits(sample.Value) {
			case 1 << 63:
				fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"first","label":"group"},"value":[%s,"-0"]}]}}`, sampleTime)
			case value.StaleNaN:
				fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
			default:
				t.Errorf("unexpected first sample %+v", sample)
			}
		default:
			t.Errorf("unexpected query %q", expr)
		}
	})
	write := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data := parsedWrite(t, r)
		mu.Lock()
		defer mu.Unlock()
		for _, series := range data.Timeseries {
			if len(series.Samples) != 1 {
				t.Errorf("unexpected append: %+v", series)
				continue
			}
			var builder labels.ScratchBuilder
			label := series.ToLabels(&builder, nil)
			metric := label.Get("__name__")
			sample := series.Samples[0]
			if sample.Timestamp != tick.Add(-time.Minute).UnixMilli() {
				t.Errorf("write timestamp %d", sample.Timestamp)
			}
			if metric == "second" && label.Get("label") != "rule" {
				t.Errorf("rule label precedence: %s", label)
			}
			visible[metric] = sample
			events = append(events, "write:"+metric)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	e := newTestEvaluator(t, query, write)
	key := rulestore.Key{Tenant: testTenant, Namespace: "ns", Group: "chain"}
	put(t, e, key, rulestore.Group{
		Labels: []rulestore.Label{{Name: "label", Value: "group"}},
		Rules: []rulestore.Rule{
			{Record: "first", Expr: "source"},
			{Record: "second", Expr: "first", Labels: []rulestore.Label{{Name: "label", Value: "rule"}}},
		},
	})
	refresh(t, e)
	g := find(t, e, key).group
	rules.DefaultEvalIterationFunc(t.Context(), g, tick)
	mu.Lock()
	tick = tick.Add(time.Minute)
	mu.Unlock()
	rules.DefaultEvalIterationFunc(t.Context(), g, tick)
	mu.Lock()
	defer mu.Unlock()
	want := "query:source write:first query:first write:second query:source write:first query:first write:second"
	if got := strings.Join(events, " "); got != want {
		t.Errorf("execution order %s", got)
	}
	for name, sample := range visible {
		if math.Float64bits(sample.Value) != value.StaleNaN {
			t.Errorf("%s missing stale marker: %+v", name, sample)
		}
	}
}

func TestRefreshRejectsThenCancels(t *testing.T) {
	began := make(chan struct{})
	cancelled := make(chan struct{})
	query := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		close(began)
		<-r.Context().Done()
		close(cancelled)
	})
	e := newTestEvaluator(t, query, nil)
	e.runGroup = func(ctx context.Context, w *worker) {
		if w.group.Rules()[0].Name() == "old" {
			rules.DefaultEvalIterationFunc(ctx, w.group, time.Unix(1786034515, 0).UTC())
		}
		<-ctx.Done()
	}
	key := rulestore.Key{Tenant: testTenant, Namespace: "ns", Group: "changed"}
	cfg := rulestore.Group{Rules: []rulestore.Rule{{Record: "old", Expr: "input"}}}
	put(t, e, key, cfg)
	refresh(t, e)
	old := find(t, e, key)
	select {
	case <-began:
	case <-time.After(time.Second):
		t.Fatal("old group never queried")
	}
	cfg.Rules[0].Expr = "sum("
	put(t, e, key, cfg)
	if err := e.Refresh(t.Context()); err == nil || !strings.Contains(err.Error(), "parse expression") {
		t.Fatalf("invalid expression accepted: %v", err)
	}
	if find(t, e, key) != old {
		t.Fatal("failed refresh replaced last valid group")
	}
	select {
	case <-cancelled:
		t.Fatal("invalid configuration cancelled the active group")
	default:
	}
	cfg.Rules[0] = rulestore.Rule{Record: "new", Expr: "input"}
	put(t, e, key, cfg)
	refresh(t, e)
	if find(t, e, key) == old {
		t.Fatal("valid refresh kept the old group")
	}
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("successful refresh did not cancel its old query")
	}
}

func apiGet(e *Evaluator, path, tenant string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, path, nil)
	request.Header.Set(rulesapi.TenantHeader, tenant)
	e.Handler().ServeHTTP(w, request)
	return w
}

func TestRuntimeFilterAndAlertJSON(t *testing.T) {
	query := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up","instance":"a"},"value":[5,"7"]}]}}`)
	})
	write := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	e := newTestEvaluator(t, query, write)
	key := rulestore.Key{Tenant: testTenant, Namespace: "ns/a", Group: "a"}
	put(t, e, key, rulestore.Group{Rules: []rulestore.Rule{
		{Record: "recorded", Expr: "up"},
		{Alert: "Probe", Expr: "up", For: time.Minute, Annotations: []rulestore.Label{{Name: "summary", Value: "{{ $labels.instance }}"}}},
	}})
	last := key
	last.Group = "b"
	put(t, e, last, rulestore.Group{Rules: []rulestore.Rule{{Record: "last", Expr: "up"}}})
	refresh(t, e)
	g := find(t, e, key).group
	tick := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	rules.DefaultEvalIterationFunc(t.Context(), g, tick)
	if out := apiGet(e, AlertsPath, testTenant); !strings.Contains(out.Body.String(), `"state":"pending"`) {
		t.Fatalf("pending alert response: %s", out.Body)
	}
	rules.DefaultEvalIterationFunc(t.Context(), g, tick.Add(time.Minute))
	want := `{"status":"success","data":{"alerts":[{"labels":{"alertname":"Probe","instance":"a"},"annotations":{"summary":"a"},"state":"firing","activeAt":"2026-12-12T12:00:00Z","value":"7e+00"}]},"errorType":"","error":""}`
	if out := apiGet(e, AlertsPath, testTenant); out.Code != http.StatusOK || out.Body.String() != want {
		t.Fatalf("firing alert response: %d %s", out.Code, out.Body)
	}
	response := apiGet(e, RulesPath+"?file[]=ns%2Fa&rule_group[]=a&rule_name[]=Probe&type=alert&exclude_alerts=true", testTenant)
	body := response.Body.String()
	if response.Code != http.StatusOK || strings.Contains(body, "recorded") ||
		!strings.Contains(body, `"alerts":null,"health":"ok"`) || !strings.Contains(body, `"name":"Probe"`) {
		t.Fatalf("filtered rules: %d %s", response.Code, body)
	}
	page := apiGet(e, RulesPath+"?type=record&group_limit=1", testTenant)
	var envelope struct{ Data rulesView }
	if err := json.Unmarshal(page.Body.Bytes(), &envelope); err != nil || envelope.Data.NextToken == "" ||
		len(envelope.Data.Groups) != 1 || envelope.Data.Groups[0].Name != "a" {
		t.Fatalf("first page: %s (%v)", page.Body, err)
	}
	page = apiGet(e, RulesPath+"?type=record&group_limit=1&group_next_token="+url.QueryEscape(envelope.Data.NextToken), testTenant)
	if err := json.Unmarshal(page.Body.Bytes(), &envelope); err != nil ||
		len(envelope.Data.Groups) != 1 || envelope.Data.Groups[0].Name != "b" {
		t.Fatalf("second page: %s (%v)", page.Body, err)
	}
	for path, status := range map[string]int{
		RulesPath + "?type=other":       http.StatusBadRequest,
		RulesPath + "?exclude_alerts=3": http.StatusBadRequest,
		RulesPath + "?group_limit=-2":   http.StatusBadRequest,
	} {
		if got := apiGet(e, path, testTenant).Code; got != status {
			t.Errorf("%s: %d", path, got)
		}
	}
	for _, foreign := range []string{"", "other", testTenant + "|other"} {
		if got := apiGet(e, AlertsPath, foreign).Code; got != http.StatusUnauthorized {
			t.Errorf("accepted foreign tenant %q: %d", foreign, got)
		}
	}
}
