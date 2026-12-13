package rulesapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/promruler/rulefederation"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

func TestFederatedConfigAdmission(t *testing.T) {
	bucket, err := rulestore.OpenFilesystem(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer bucket.Close()
	store := rulestore.Store{Bucket: bucket}
	grants := rulefederation.Grants{"owner": {"a", "b"}}
	enabled := New(store, Options{RuleFederation: true, FederationGrants: grants})
	disabled := New(store, Options{})
	const yaml = "name: example\nrules: [{record: sample, expr: 'vector(1)'}]\n"
	for _, tc := range []struct {
		handler http.Handler
		sources string
		status  int
	}{
		{enabled, "[b, a, b]", http.StatusAccepted},
		{enabled, "[b, 'a|private']", http.StatusForbidden},
		{enabled, "['']", http.StatusBadRequest},
		{enabled, "[..]", http.StatusBadRequest},
		{disabled, "[a]", http.StatusBadRequest},
	} {
		req := httptest.NewRequest(http.MethodPost, Path+"/ns", strings.NewReader(yaml+"source_tenants: "+tc.sources+"\n"))
		req.Header.Set(TenantHeader, "owner")
		res := httptest.NewRecorder()
		tc.handler.ServeHTTP(res, req)
		if res.Code != tc.status {
			t.Fatalf("sources %s: got %d %q, want %d", tc.sources, res.Code, res.Body, tc.status)
		}
	}
	req := httptest.NewRequest(http.MethodGet, Path+"/ns/example", nil)
	req.Header.Set(TenantHeader, "owner")
	res := httptest.NewRecorder()
	disabled.ServeHTTP(res, req)
	if res.Code != http.StatusOK || !strings.Contains(res.Body.String(), "source_tenants:\n    - b\n    - a\n    - b") {
		t.Fatalf("disabled config read: got %d %q", res.Code, res.Body)
	}
}
