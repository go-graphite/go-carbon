package ruler

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"

	"github.com/go-graphite/go-carbon/internal/promruler/rulefederation"
	"github.com/go-graphite/go-carbon/internal/promruler/rulesapi"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

func TestFederatedEvaluation(t *testing.T) {
	const frontendError = "{\"status\":\"error\",\"error\":\"selector limit\"}\n"
	for _, tc := range []struct {
		name      string
		sources   []string
		header    string
		query     string
		labelJSON string
		status    int
		lastError string
	}{
		{name: "singleton", sources: []string{"a"}, header: "a", query: "up"},
		{name: "duplicate singleton", sources: []string{"a", "a"}, header: "a", query: "up"},
		{name: "collision", sources: []string{"b", "a", "b"}, header: "a|b", query: "up",
			labelJSON: `"__tenant_id__":"a","original___tenant_id__":"stored"`},
		{name: "matcher left to frontend", sources: []string{"b", "a"}, header: "a|b", query: `up{__tenant_id__="b"}`,
			labelJSON: `"__tenant_id__":"b"`},
		{name: "private source", sources: []string{"a|private"}, query: "up",
			lastError: "rpc error: code = Code(403) desc = " + rulefederation.Denied + "\n"},
		{name: "malformed", sources: []string{".."}, query: "up",
			lastError: "rpc error: code = Code(401) desc = tenant ID is '.' or '..'\n"},
		{name: "empty", sources: []string{""}, query: "up",
			lastError: "rpc error: code = Code(401) desc = no org id\n"},
		{name: "partial empty", sources: []string{"a", ""}, query: "up",
			lastError: "rpc error: code = Code(401) desc = no org id\n"},
		{name: "frontend error", sources: []string{"a", "b"}, header: "a|b", query: "up", status: 422,
			lastError: "rpc error: code = Code(422) desc = " + frontendError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sourceQueries, writes atomic.Int32
			query := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if err := r.ParseForm(); err != nil {
					t.Error(err)
				}
				scope := r.Header.Get(rulesapi.TenantHeader)
				metric := ""
				if scope != testTenant {
					sourceQueries.Add(1)
					if scope != tc.header || r.Form.Get("query") != tc.query || r.Method != http.MethodPost {
						t.Errorf("query scope=%q query=%q method=%s", scope, r.Form.Get("query"), r.Method)
					}
					if tc.status != 0 {
						w.WriteHeader(tc.status)
						fmt.Fprint(w, frontendError)
						return
					}
					metric = tc.labelJSON
				}
				fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{%s},"value":[5,"7"]}]}}`, metric)
			})
			write := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				for _, row := range parsedWrite(t, r).Timeseries {
					writes.Add(1)
					metric := make(map[string]string, len(row.Labels))
					for _, label := range row.Labels {
						metric[label.Name] = label.Value
					}
					if metric["__name__"] == "federated" && tc.labelJSON != "" {
						if metric["__tenant_id__"] == "" {
							t.Errorf("write dropped virtual label: %v", row.Labels)
						}
						if strings.Contains(tc.labelJSON, "original___tenant_id__") && metric["original___tenant_id__"] != "stored" {
							t.Errorf("write dropped stored label: %v", row.Labels)
						}
					}
				}
				w.WriteHeader(http.StatusNoContent)
			})
			e := newTestEvaluatorWithOptions(t, query, write, func(opts *Options) {
				opts.RuleFederation = true
				opts.TenantFederation = true
				opts.FederationGrants = rulefederation.Grants{testTenant: {"a", "b"}}
			})
			fed := rulestore.Key{Tenant: testTenant, Namespace: "ns", Group: "fed"}
			ordinary := rulestore.Key{Tenant: testTenant, Namespace: "ns", Group: "ordinary"}
			put(t, e, fed, rulestore.Group{SourceTenants: tc.sources, Rules: []rulestore.Rule{{Record: "federated", Expr: tc.query}}})
			put(t, e, ordinary, rulestore.Group{Rules: []rulestore.Rule{{Record: "normal", Expr: "up"}}})
			refresh(t, e)
			tick := time.Unix(1786034515, 0).UTC()
			worker := find(t, e, fed)
			if !slices.Equal(worker.sources.runtime(), tc.sources) {
				t.Fatalf("pre-evaluation sources: %v", worker.sources.runtime())
			}
			e.evaluateTick(t.Context(), worker, tick)
			e.evaluateTick(t.Context(), find(t, e, ordinary), tick)
			body := apiGet(e, RulesPath, testTenant).Body.String()
			wantWrites := int32(2)
			if tc.lastError != "" {
				wantWrites--
				err := worker.group.Rules()[0].LastError()
				if err == nil || err.Error() != tc.lastError {
					t.Fatalf("lastError=%q, want %q", err, tc.lastError)
				}
				if !strings.Contains(body, `"health":"err"`) {
					t.Fatalf("runtime API reports no rule error: %s", body)
				}
			}
			wantQueries := int32(0)
			if tc.header != "" {
				wantQueries++
			}
			if sourceQueries.Load() != wantQueries || writes.Load() != wantWrites {
				t.Fatalf("source queries=%d writes=%d, want %d/%d", sourceQueries.Load(), writes.Load(), wantQueries, wantWrites)
			}
			if !strings.Contains(body, `"health":"ok"`) {
				t.Fatalf("ordinary sibling is unhealthy: %s", body)
			}
		})
	}
}

func TestFederatedRefreshAndDisabledGroups(t *testing.T) {
	e := newTestEvaluator(t, nil, nil)
	fed := rulestore.Key{Tenant: testTenant, Namespace: "ns", Group: "fed"}
	cfg := rulestore.Group{SourceTenants: []string{"b", "a", "a"}, Rules: []rulestore.Rule{{Record: "result", Expr: "vector(1)"}}}
	put(t, e, fed, cfg)
	normal := rulestore.Key{Tenant: testTenant, Namespace: "ns", Group: "normal"}
	put(t, e, normal, rulestore.Group{Rules: cfg.Rules})
	refresh(t, e)
	if len(e.groups) != 1 || find(t, e, normal) == nil {
		t.Fatalf("disabled federation loaded %d groups", len(e.groups))
	}
	e.opts.RuleFederation = true
	refresh(t, e)
	w := find(t, e, fed)
	w.sources.queried()
	if want := []string{"a", "b", "b"}; !slices.Equal(w.sources.runtime(), want) {
		t.Fatalf("runtime sources %v, want %v", w.sources.runtime(), want)
	}
	stored, err := e.opts.Store.Get(t.Context(), fed)
	if err != nil || !slices.Equal(stored.SourceTenants, cfg.SourceTenants) {
		t.Fatalf("stored group changed: %+v, %v", stored, err)
	}
	refresh(t, e)
	if find(t, e, fed) != w {
		t.Fatal("unchanged scope replaced its worker")
	}
	cfg.SourceTenants = []string{"c"}
	put(t, e, fed, cfg)
	refresh(t, e)
	if find(t, e, fed) == w {
		t.Fatal("scope edit kept its old worker")
	}
}

func TestFederatedRestoreUsesOwner(t *testing.T) {
	var reads, writes atomic.Int32
	read := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		parsedRead(t, r)
		body, err := (&prompb.ReadResponse{Results: []*prompb.QueryResult{{}}}).Marshal()
		if err != nil {
			t.Error(err)
		}
		_, _ = w.Write(snappy.Encode(nil, body))
	}))
	t.Cleanup(read.Close)
	query := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get(rulesapi.TenantHeader); got != "a" {
			t.Errorf("query tenant %q, want a", got)
		}
		fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"instance":"node"},"value":[5,"7"]}]}}`)
	})
	write := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writes.Add(int32(len(parsedWrite(t, r).Timeseries)))
		w.WriteHeader(http.StatusNoContent)
	})
	e := newTestEvaluatorWithOptions(t, query, write, func(opts *Options) {
		opts.RuleFederation = true
		opts.FederationGrants = rulefederation.Grants{testTenant: {"a"}}
		opts.ReadURL = read.URL
		opts.ForOutageTolerance = time.Hour
		opts.ForGracePeriod = time.Minute
	})
	key := rulestore.Key{Tenant: testTenant, Namespace: "ns", Group: "alert"}
	put(t, e, key, rulestore.Group{SourceTenants: []string{"a"}, Rules: []rulestore.Rule{{Alert: "Probe", Expr: "up", For: 5 * time.Minute}}})
	refresh(t, e)
	w := find(t, e, key)
	tick := time.Unix(1786034515, 0).UTC()
	e.now = func() time.Time { return tick }
	for i := range 3 {
		e.evaluateTick(t.Context(), w, tick.Add(time.Duration(i)*time.Minute))
	}
	if reads.Load() != 1 || writes.Load() != 2 {
		t.Fatalf("owner reads=%d writes=%d, want 1/2", reads.Load(), writes.Load())
	}
}
