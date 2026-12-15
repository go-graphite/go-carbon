package ruler

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/promruler/rulelease"
	"github.com/go-graphite/go-carbon/internal/promruler/rulesapi"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

func TestFleetRuntimeOwnershipAndPagination(t *testing.T) {
	a := newTestEvaluator(t, nil, nil)
	b := newTestEvaluator(t, nil, nil)
	c := newTestEvaluator(t, nil, nil)

	// These group names deliberately collide when joined with '/'.
	first := routableGroup(t, a, "a", "0-first", "First", 1)
	old := routableGroup(t, a, "a", "b/g", "Old", 2)
	next := routableGroup(t, b, "a", "b/g", "New", 3)
	last := routableGroup(t, b, "a/b", "g", "Last", 1)
	refresh(t, a)
	refresh(t, b)
	for e, groups := range map[*Evaluator][]rulelease.Token{a: {first, old}, b: {next, last}} {
		for _, lease := range groups {
			key, err := rulestore.ParseKey(lease.Key)
			if err != nil {
				t.Fatal(err)
			}
			find(t, e, key).lease = lease
		}
	}

	tokenFile := filepath.Join(t.TempDir(), "bearer")
	if err := os.WriteFile(tokenFile, []byte("owner-secret\n"), 0600); err != nil {
		t.Fatal(err)
	}
	names := map[*Evaluator]string{a: "a", b: "b", c: "c"}
	roster := rulelease.Roster{Members: []string{"a", "b", "c"}, RuntimeURLs: map[string]string{}}
	for e, member := range names {
		routing, err := newOwnerRouting(func(context.Context) (rulelease.Roster, error) {
			current := roster
			current.Self = member
			return current, nil
		}, tokenFile, testTenant)
		if err != nil {
			t.Fatal(err)
		}
		e.ownerRouting = routing
		t.Cleanup(routing.client.CloseIdleConnections)
		server := httptest.NewServer(e.Handler())
		t.Cleanup(server.Close)
		roster.RuntimeURLs[member] = server.URL
	}

	get := func(e *Evaluator, query string) rulesView {
		t.Helper()
		w := apiGet(e, RulesPath+query, testTenant)
		if w.Code != http.StatusOK {
			t.Fatalf("%s returned %d %s", query, w.Code, w.Body)
		}
		var response struct{ Data rulesView }
		if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
			t.Fatal(err)
		}
		return response.Data
	}
	for _, evaluator := range []*Evaluator{a, b, c} {
		result := get(evaluator, "")
		var ordered []string
		for _, group := range result.Groups {
			ordered = append(ordered, group.Rules[0].(recordingView).Name)
		}
		if want := []string{"First", "New", "Last"}; !reflect.DeepEqual(ordered, want) {
			t.Fatalf("groups %v, want %v", ordered, want)
		}
		if got := get(evaluator, "?rule_name=Old"); len(got.Groups) != 0 {
			t.Fatalf("filter resurrected the stale generation: %+v", got)
		}
		if got := get(evaluator, "?rule_name=Old&rule_name%5B%5D=Last&match%5B%5D=%7Bignored%7D"); len(got.Groups) != 1 || got.Groups[0].File != "a/b" {
			t.Fatalf("bracketed and match selector behavior: %+v", got)
		}
	}
	page := get(c, "?group_limit=1")
	if len(page.Groups) != 1 || page.Groups[0].Name != "0-first" || page.NextToken == "" {
		t.Fatalf("page 1: %+v", page)
	}

	// The owner changes after the cursor has been issued. Keep both versions
	// visible during the exchange and advance the previous owner's generation.
	oldKey, err := rulestore.ParseKey(old.Key)
	if err != nil {
		t.Fatal(err)
	}
	a.mu.Lock()
	find(t, a, oldKey).lease.Epoch = 4
	a.mu.Unlock()
	page = get(c, "?group_limit=2&group_next_token="+url.QueryEscape(page.NextToken))
	if len(page.Groups) != 2 || page.Groups[0].Rules[0].(recordingView).Name != "Old" || page.Groups[1].File != "a/b" || page.NextToken != "" {
		t.Fatalf("page 2 after move: %+v", page)
	}

	if w := apiGet(c, AlertsPath+"?group_limit=bad&type=bad", testTenant); w.Code != 200 || !strings.Contains(w.Body.String(), `"alerts":[]`) {
		t.Fatalf("alerts ignore rules filters: %d %s", w.Code, w.Body)
	}
	for _, tenant := range []string{"", "foreign", testTenant + "|foreign"} {
		if w := apiGet(c, RulesPath, tenant); w.Code != http.StatusUnauthorized {
			t.Fatalf("tenant %q: %d", tenant, w.Code)
		}
	}
	peerBearer, err := ownerBearer(tokenFile, testTenant)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		tenant, bearer string
		want           int
	}{
		{testTenant, "", 401},
		{testTenant, "Bearer wrong", 401},
		{testTenant, "Bearer owner-secret", 401},
		{"foreign", peerBearer, 401},
		{testTenant, peerBearer, 200},
	} {
		req := httptest.NewRequest(http.MethodGet, ownerRuntimePath, nil)
		req.Header.Set(rulesapi.TenantHeader, test.tenant)
		req.Header.Set("Authorization", test.bearer)
		w := httptest.NewRecorder()
		b.Handler().ServeHTTP(w, req)
		if w.Code != test.want {
			t.Errorf("peer authentication status %d, want %d", w.Code, test.want)
		}
	}

	for _, peer := range []string{"", "http://127.0.0.1:0"} {
		roster.RuntimeURLs["b"] = peer
		w := apiGet(c, RulesPath, testTenant)
		if w.Code != http.StatusInternalServerError || strings.Contains(w.Body.String(), "127.0.0.1") {
			t.Fatalf("peer failure returned %d %s", w.Code, w.Body)
		}
	}
	roster.Members = nil
	if w := apiGet(c, AlertsPath, testTenant); w.Code != http.StatusInternalServerError {
		t.Fatalf("empty roster returned %d %s", w.Code, w.Body)
	}
}

func routableGroup(t *testing.T, e *Evaluator, namespace, group, name string, epoch uint64) rulelease.Token {
	t.Helper()
	key := rulestore.Key{Tenant: testTenant, Namespace: namespace, Group: group}
	put(t, e, key, rulestore.Group{Rules: []rulestore.Rule{{Record: name, Expr: "vector(1)"}}})
	object, err := key.ObjectKey()
	if err != nil {
		t.Fatal(err)
	}
	return rulelease.Token{Key: object, Epoch: epoch}
}

func TestOwnerRoutingSingleReplicaRetainsResponse(t *testing.T) {
	e := newTestEvaluator(t, nil, nil)
	t.Cleanup(func() { e.ownerRouting = nil })
	routableGroup(t, e, "ns/a", "a", "First", 1)
	routableGroup(t, e, "ns/a", "b", "Last", 1)
	refresh(t, e)
	paths := []string{RulesPath, RulesPath + "?group_limit=1", RulesPath + "?rule_name=missing",
		RulesPath + "?type=BAD&exclude_alerts=bad", AlertsPath, AlertsPath + "?group_limit=-2", ownerRuntimePath}
	for _, path := range paths {
		before := apiGet(e, path, testTenant)
		e.ownerRouting = &ownerRouting{roster: func(context.Context) (rulelease.Roster, error) {
			return rulelease.Roster{Self: "a", Members: []string{"a"}}, nil
		}}
		if path != ownerRuntimePath {
			after := apiGet(e, path, testTenant)
			if before.Code != after.Code || before.Body.String() != after.Body.String() {
				t.Errorf("%s changed from %d %s to %d %s", path, before.Code, before.Body, after.Code, after.Body)
			}
		} else if before.Code != http.StatusNotFound {
			t.Fatalf("disabled internal endpoint returned %d", before.Code)
		}
		e.ownerRouting = nil
	}
	e.ownerRouting = &ownerRouting{roster: func(context.Context) (rulelease.Roster, error) {
		return rulelease.Roster{}, errors.New("private roster error")
	}}
	w := apiGet(e, RulesPath, testTenant)
	if w.Code != http.StatusInternalServerError || strings.Contains(w.Body.String(), "private") {
		t.Fatalf("roster error: %d %s", w.Code, w.Body)
	}
}
