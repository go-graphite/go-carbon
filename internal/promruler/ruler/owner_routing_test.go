package ruler

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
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
		if got := get(evaluator, "?group_limit=1"); got.Groups == nil || len(got.Groups) != 0 || got.NextToken != "" {
			t.Fatalf("tenant with no groups: %+v", got)
		}
		if w := apiGet(evaluator, AlertsPath, testTenant); w.Code != 200 || !strings.Contains(w.Body.String(), `"alerts":[]`) {
			t.Fatalf("tenant with no alerts: %d %s", w.Code, w.Body)
		}
	}

	apply := func(e *Evaluator, groups ...rulelease.Token) {
		t.Helper()
		refresh(t, e)
		for _, lease := range groups {
			key, err := rulestore.ParseKey(lease.Key)
			if err != nil {
				t.Fatal(err)
			}
			find(t, e, key).lease = lease
		}
	}
	first := routableGroup(t, a, "a", "0-first", "First", 1)
	apply(a, first)
	for _, evaluator := range []*Evaluator{a, b, c} {
		got := get(evaluator, "")
		if len(got.Groups) != 1 || got.Groups[0].Name != "0-first" {
			t.Fatalf("tenant with groups on one replica: %+v", got)
		}
	}
	// These group names deliberately collide when joined with '/'.
	old := routableGroup(t, a, "a", "b/g", "Old", 2)
	next := routableGroup(t, b, "a", "b/g", "New", 3)
	last := routableGroup(t, b, "a/b", "g", "Last", 1)
	apply(a, first, old)
	apply(b, next, last)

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

	replicas := []*Evaluator{a, b, c}
	for i := range replicas {
		var got []string
		cursor := ""
		for j := range replicas {
			query := "?group_limit=1&group_next_token=" + url.QueryEscape(cursor)
			page := get(replicas[(i+j)%len(replicas)], query)
			if len(page.Groups) != 1 {
				t.Fatalf("replica %d page %d: %+v", i, j, page)
			}
			got = append(got, page.Groups[0].Rules[0].(recordingView).Name)
			cursor = page.NextToken
		}
		if want := []string{"First", "Old", "Last"}; !slices.Equal(got, want) || cursor != "" {
			t.Fatalf("replica %d walk: got %v, want %v, final cursor %q", i, got, want, cursor)
		}
	}

	if w := apiGet(c, AlertsPath+"?group_limit=bad&type=bad", testTenant); w.Code != 200 || !strings.Contains(w.Body.String(), `"alerts":[]`) {
		t.Fatalf("alerts ignore rules filters: %d %s", w.Code, w.Body)
	}
	for _, tenant := range []string{"", testTenant + "|foreign"} {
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

func TestFleetRuntimeEmptyTenant(t *testing.T) {
	const emptyRules = `{"status":"success","data":{"groups":[]},"errorType":"","error":""}`
	const emptyAlerts = `{"status":"success","data":{"alerts":[]},"errorType":"","error":""}`
	for _, federation := range []bool{false, true} {
		e := &Evaluator{opts: Options{Tenant: testTenant, TenantFederation: federation}}
		e.ownerRouting = &ownerRouting{roster: func(context.Context) (rulelease.Roster, error) {
			t.Fatal("foreign tenant read the configured tenant's roster")
			return rulelease.Roster{}, nil
		}}
		for _, tc := range []struct {
			path, tenant, body string
			code               int
		}{
			{RulesPath, "foreign", emptyRules, 200},
			{RulesPath + "?group_limit=1", "foreign", emptyRules, 200},
			{AlertsPath + "?group_limit=bad", "foreign", emptyAlerts, 200},
			{RulesPath + "?group_limit=bad", "foreign", `{"status":"error","data":null,"errorType":"bad_data","error":"invalid group limit value"}`, 400},
			{RulesPath, "", "no org id\n", 401},
			{AlertsPath, "", "no org id\n", 401},
		} {
			w := apiGet(e, tc.path, tc.tenant)
			if w.Code != tc.code || w.Body.String() != tc.body {
				t.Errorf("federation=%t %s tenant %q: got %d %s, want %d %s",
					federation, tc.path, tc.tenant, w.Code, w.Body, tc.code, tc.body)
			}
		}
		if federation {
			if w := apiGet(e, RulesPath, "foreign|foreign"); w.Code != 200 || w.Body.String() != emptyRules {
				t.Errorf("normalized foreign tenant: %d %s", w.Code, w.Body)
			}
		}
		e.ownerRouting = nil
		if w := apiGet(e, RulesPath, "foreign"); w.Code != 401 || w.Body.String() != "no org id\n" {
			t.Errorf("flag off: %d %s", w.Code, w.Body)
		}
	}
}

func TestFleetRuleCursorIdentity(t *testing.T) {
	first := ruleGroupView{File: " ", Name: "first", Rules: []any{recordingView{Name: "First"}}}
	for _, tc := range []struct {
		namespace, group string
	}{
		{"a/b", "one"},
		{"a%2Fb", "one"},
		{"ns", "one/two"},
		{"ns", "one%2Ftwo"},
		{"n+space", "a b"},
		{"n space", "a+b"},
		{"café", "☃"},
		{"cafe\u0301", "☃"},
		{" ", "\u200b"},
		{strings.Repeat("n", 150), strings.Repeat("g", 151)},
	} {
		target := ruleGroupView{File: tc.namespace, Name: tc.group, Rules: []any{recordingView{Name: "Next"}}}
		groups := []ruleGroupView{first, target}
		token := base64.URLEncoding.EncodeToString([]byte(tc.namespace + "/" + tc.group))
		page := fleetRules(groups, ruleFilter{limit: 1})
		if len(page.Groups) != 1 || page.Groups[0].Name != first.Name || page.NextToken != token {
			t.Errorf("%q/%q first page: %+v, want token %q", tc.namespace, tc.group, page, token)
		}
		page = fleetRules(groups, ruleFilter{limit: 1, token: token})
		if len(page.Groups) != 1 || page.Groups[0].File != tc.namespace || page.Groups[0].Name != tc.group || page.NextToken != "" {
			t.Errorf("%q/%q continuation: %+v", tc.namespace, tc.group, page)
		}
	}
}

func TestFleetRuleCursorWalk(t *testing.T) {
	names := []string{"a", "a%2Fb", "a%2fb", "a+b", "a b", "a/b", "b/g", "g",
		"café", "cafe\u0301", "\u200b", "東京", "☃", " "}
	rng := rand.New(rand.NewPCG(12, 16))
	type identity struct{ file, name string }

	for range 12 {
		keys := map[identity]bool{
			{"a", "0-first"}: true, {"a", "b/g"}: true, {"a/b", "g"}: true,
			{"a%2Fb", "g"}: true,
		}
		for len(keys) < 24 {
			keys[identity{names[rng.IntN(len(names))], names[rng.IntN(len(names))]}] = true
		}

		var groups []ruleGroupView
		wireCounts := make(map[string]int)
		for key := range keys {
			groups = append(groups, ruleGroupView{
				File: key.file, Name: key.name, Rules: []any{recordingView{Name: "metric"}},
			})
			wireCounts[key.file+"/"+key.name]++
		}
		slices.SortFunc(groups, func(a, b ruleGroupView) int {
			return strings.Compare(a.File+"\x00"+a.Name, b.File+"\x00"+b.Name)
		})

		for limit := 1; limit <= 5; limit++ {
			cursor := ""
			for i := 0; i < len(groups); i += limit {
				page := fleetRules(groups, ruleFilter{limit: limit, token: cursor})
				end := min(i+limit, len(groups))
				if !slices.EqualFunc(page.Groups, groups[i:end], func(a, b ruleGroupView) bool {
					return a.File == b.File && a.Name == b.Name
				}) {
					t.Fatalf("limit %d offset %d: got %+v, want %+v", limit, i, page.Groups, groups[i:end])
				}
				if end == len(groups) {
					if page.NextToken != "" {
						t.Fatalf("last page has cursor %q", page.NextToken)
					}
					break
				}
				key := groups[end].File + "/" + groups[end].Name
				payload, err := base64.URLEncoding.DecodeString(page.NextToken)
				if err != nil || len(payload) == 0 || page.NextToken == cursor {
					t.Fatalf("limit %d offset %d: invalid or repeated cursor %q", limit, i, page.NextToken)
				}
				if (wireCounts[key] == 1 && string(payload) != key) ||
					(wireCounts[key] > 1 && strings.Contains(string(payload), "/")) {
					t.Fatalf("limit %d offset %d: unexpected payload %q for %q", limit, i, payload, key)
				}
				cursor = page.NextToken
			}
		}
	}
}

func TestFleetRuleCursorCollisionAfterDeletion(t *testing.T) {
	groups := []ruleGroupView{
		{File: "a", Name: "0-first", Rules: []any{recordingView{Name: "First"}}},
		{File: "a", Name: "b/g", Rules: []any{recordingView{Name: "Earlier"}}},
		{File: "a%2Fb", Name: "g", Rules: []any{recordingView{Name: "Middle"}}},
		{File: "a/b", Name: "g", Rules: []any{recordingView{Name: "Later"}}},
		{File: "z", Name: "z", Rules: []any{recordingView{Name: "Last"}}},
	}
	legacy := base64.URLEncoding.EncodeToString([]byte("a/b/g"))
	start := fleetRules(groups, ruleFilter{limit: 1, token: legacy})
	if len(start.Groups) != 1 || start.Groups[0].Name != "b/g" {
		t.Fatalf("legacy collision did not resume at the earliest pair: %+v", start)
	}
	first := fleetRules(groups, ruleFilter{limit: 1})
	later := fleetRules(groups, ruleFilter{limit: 3})
	for i, tc := range []struct {
		delete int
		token  string
		want   string
	}{
		{1, first.NextToken, "Middle"},
		{3, later.NextToken, "Last"},
	} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			current := slices.Delete(slices.Clone(groups), tc.delete, tc.delete+1)
			page := fleetRules(current, ruleFilter{limit: 1, token: tc.token})
			if len(page.Groups) != 1 || page.Groups[0].Rules[0].(recordingView).Name != tc.want {
				t.Fatalf("after deleting %+v: got %+v, want %s", groups[tc.delete], page, tc.want)
			}
		})
	}
}

func TestFleetRuleCursorPaddingAndDeletedGroup(t *testing.T) {
	groups := []ruleGroupView{
		{File: "ns", Name: "aa", Rules: []any{recordingView{Name: "First"}}},
		{File: "ns", Name: "ab", Rules: []any{recordingView{Name: "Second"}}},
		{File: "ns", Name: "ac", Rules: []any{recordingView{Name: "Third"}}},
	}
	token := fleetRules(groups, ruleFilter{limit: 1}).NextToken
	if token != "bnMvYWI=" {
		t.Fatalf("cursor for ns/ab: %q", token)
	}
	for _, tc := range []struct {
		token string
		want  []string
	}{
		{token, []string{"ab", "ac"}},
		{strings.TrimRight(token, "="), []string{"aa", "ab", "ac"}},
		{"bnMvYWI==", []string{"ab", "ac"}},
		{"bnMvYWFh", []string{"ab", "ac"}}, // Valid token whose decoded identity is absent.
	} {
		page := fleetRules(groups, ruleFilter{token: tc.token})
		var got []string
		for _, group := range page.Groups {
			got = append(got, group.Name)
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("cursor %q: groups %v, want %v", tc.token, got, tc.want)
		}
	}
	page := fleetRules([]ruleGroupView{groups[0], groups[2]}, ruleFilter{token: token})
	if len(page.Groups) != 1 || page.Groups[0].Name != "ac" {
		t.Errorf("continuation after deletion: %+v", page)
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
