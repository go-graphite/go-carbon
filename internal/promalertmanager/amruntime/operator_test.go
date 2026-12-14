package amruntime

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertsapi"
	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
)

type operatorTestBucket struct {
	objects map[string][]byte
	err     error
}

func (b *operatorTestBucket) Get(_ context.Context, key string) ([]byte, error) {
	if b.err != nil {
		return nil, b.err
	}
	if data, ok := b.objects[key]; ok {
		return data, nil
	}
	return nil, alertstore.ErrNotFound
}

func (*operatorTestBucket) Put(context.Context, string, []byte) error {
	panic("operator handler wrote an object")
}

func (*operatorTestBucket) Delete(context.Context, string) error {
	panic("operator handler deleted an object")
}

func operatorFixture(t *testing.T, operator *OperatorOptions, tenants ...string) (*Runtime, *operatorTestBucket) {
	t.Helper()
	b := &operatorTestBucket{objects: map[string][]byte{}}
	r, err := New(Options{
		Store: alertstore.Store{Bucket: b}, Tenants: tenants, AllTenants: len(tenants) == 0,
		ExternalURL:  &url.URL{Scheme: "http", Host: "127.0.0.1:8080", Path: Prefix},
		PollInterval: time.Hour, PersistInterval: time.Hour, Retention: time.Hour,
		Operator: operator, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	return r, b
}

func operatorRequest(h http.Handler, method, path string, headers http.Header) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	req := httptest.NewRequest(method, path, nil)
	if headers != nil {
		req.Header = headers
	}
	h.ServeHTTP(w, req)
	return w
}

func TestOperatorStatusAndRingLifecycle(t *testing.T) {
	r, bucket := operatorFixture(t, &OperatorOptions{}, "fixture")
	h := r.OperatorHandler()
	acceptJSON := http.Header{"Accept": {"application/json"}}
	path := operatorPrefix + "ring"
	status := func(want string) {
		t.Helper()
		w := operatorRequest(h, http.MethodGet, operatorPrefix+"status?format=json", acceptJSON)
		if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "text/html; charset=utf-8" ||
			!strings.Contains(w.Body.String(), "Alertmanager Status: "+want+"</h1>") {
			t.Fatalf("status: %d %q %q", w.Code, w.Header().Get("Content-Type"), w.Body.String())
		}
	}
	startingRing := func() {
		t.Helper()
		w := operatorRequest(h, http.MethodGet, path, acceptJSON)
		if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "text/html; charset=utf-8" ||
			!strings.Contains(w.Body.String(), "Alertmanager is not running yet.") {
			t.Fatalf("starting ring: %d %q %q", w.Code, w.Header().Get("Content-Type"), w.Body.String())
		}
	}
	readRing := func() operatorRingView {
		t.Helper()
		w := operatorRequest(h, http.MethodGet, path, acceptJSON)
		var view operatorRingView
		if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "application/json" {
			t.Fatalf("ring status: %d %q", w.Code, w.Header().Get("Content-Type"))
		}
		if err := json.Unmarshal(w.Body.Bytes(), &view); err != nil {
			t.Fatal(err)
		}
		return view
	}

	status("Starting")
	startingRing()
	bucket.err = errors.New("private store endpoint")
	r.reconcile(t.Context())
	startingRing()

	bucket.err = nil
	r.reconcile(t.Context())
	status("Running")
	view := readRing()
	if len(view.Shards) != 1 || view.Shards[0].State != "ACTIVE" || view.Shards[0].Timestamp.IsZero() {
		t.Fatalf("initial reconciliation: %+v", view)
	}
	last := view.Shards[0].Timestamp
	bucket.err = errors.New("private store endpoint")
	r.reconcile(t.Context())
	status("Running")
	view = readRing()
	if shard := view.Shards[0]; shard.State != "UNHEALTHY" || !shard.Timestamp.Equal(last) {
		t.Fatalf("degraded replica: %+v", shard)
	}

	r.operator.phase.Store(operatorStopping)
	status("Stopping")
	startingRing()
}

func TestOperatorRingOnlyReportsObservedPeers(t *testing.T) {
	r, _ := operatorFixture(t, &OperatorOptions{}, "fixture")
	now := time.Now()
	r.now = func() time.Time { return now }
	r.reconcile(t.Context())
	r.replication = &replication{
		client: &http.Client{Transport: peerRoundTrip(func(req *http.Request) (*http.Response, error) {
			if req.URL.Host == "private-peer-one.invalid:1234" {
				return peerReply(http.StatusNoContent), nil
			}
			return peerReply(http.StatusForbidden), nil
		})},
		peers: []*replicationPeer{
			{url: "https://private-peer-one.invalid:1234", operatorAck: new(atomic.Int64)},
			{url: "https://private-peer-two.invalid:2345", operatorAck: new(atomic.Int64)},
		},
	}
	for _, peer := range r.replication.peers {
		if _, err := r.replication.send(t.Context(), peer, nil); err != nil {
			t.Fatal(err)
		}
	}
	now = time.Now()
	view := r.operatorReplicas(operatorRunning)
	if view.Shards[1].State != "ACTIVE" || view.Shards[2].State != "UNKNOWN" {
		t.Fatalf("peer observations: %+v", view.Shards)
	}
	now = now.Add(5 * peerProbeEvery)
	if view := r.operatorReplicas(operatorRunning); view.Shards[1].State != "UNHEALTHY" {
		t.Fatalf("stale peer: %+v", view.Shards)
	}
	for _, accept := range []string{"text/html", "application/json"} {
		w := operatorRequest(r.OperatorHandler(), http.MethodGet, operatorPrefix+"ring?tokens=true", http.Header{"Accept": {accept}})
		body := w.Body.String()
		if w.Code != http.StatusOK || strings.Contains(body, "private-peer") ||
			strings.Contains(body, "<form") || strings.Contains(body, "Forget") ||
			!strings.Contains(body, "peer-1") {
			t.Fatalf("ring leaks unavailable or private state: %d %q", w.Code, body)
		}
	}
}

func TestOperatorRoutesRejectTenantPeerAndMutations(t *testing.T) {
	r, _ := operatorFixture(t, &OperatorOptions{}, "fixture")
	public, operator := r.Handler(alertsapi.Limits{}), r.OperatorHandler()
	for _, path := range []string{"status", "configs", "ring"} {
		path = operatorPrefix + path
		for _, headers := range []http.Header{
			{alertsapi.TenantHeader: {"fixture"}},
			{alertsapi.TenantHeader: {""}},
			{alertsapi.TenantHeader: {"fixture", "other"}},
			{alertsapi.PeerSignature: {"fixture"}},
		} {
			// Header.Set in real HTTP uses canonical keys and preserves empty values.
			canonical := make(http.Header)
			for key, values := range headers {
				for _, value := range values {
					canonical.Add(key, value)
				}
			}
			w := operatorRequest(public, http.MethodGet, path, canonical)
			if w.Code != http.StatusNotFound || w.Body.String() != "404 page not found\n" {
				t.Fatalf("public %s: %d %q", path, w.Code, w.Body.String())
			}
			w = operatorRequest(operator, http.MethodGet, path, canonical)
			if w.Code != http.StatusForbidden || w.Body.String() != "Forbidden\n" {
				t.Fatalf("scoped operator %s: %d %q", path, w.Code, w.Body.String())
			}
		}
		for _, method := range []string{http.MethodHead, http.MethodOptions, http.MethodPost, http.MethodPut, http.MethodDelete} {
			w := operatorRequest(operator, method, path, nil)
			if w.Code != http.StatusMethodNotAllowed || w.Body.Len() != 0 || w.Header().Get("Content-Type") != "" {
				t.Fatalf("%s %s: %d %q", method, path, w.Code, w.Body.String())
			}
		}
	}
	for _, path := range []string{operatorPrefix + "delete_tenant_config", alertsapi.ConfigPath, alertsapi.PeerPath} {
		w := operatorRequest(operator, http.MethodPost, path, nil)
		if w.Code != http.StatusNotFound {
			t.Fatalf("operator mutation %s: %d", path, w.Code)
		}
	}
	disabled, _ := operatorFixture(t, nil, "fixture")
	if w := operatorRequest(disabled.OperatorHandler(), http.MethodGet, operatorPrefix+"status", nil); w.Code != http.StatusNotFound {
		t.Fatalf("disabled operator handler: %d", w.Code)
	}
}

func TestOperatorConfigsOnlyReturnsSafeConfiguredTenants(t *testing.T) {
	r, bucket := operatorFixture(t, &OperatorOptions{}, "with-secrets", "plain", "missing")
	plain := "route:\n  receiver: discard\nreceivers:\n- name: discard\n"
	raw := strings.Replace(plain, "name: discard", "name: discard\n  webhook_configs:\n  - url: https://secret-receiver.invalid/private\n    http_config:\n      authorization:\n        credentials: secret-auth-value", 1)
	for _, cfg := range []alertstore.Config{
		{Tenant: "with-secrets", RawConfig: raw, Templates: []alertstore.Template{{Name: "secret-filename.tmpl", Body: "secret-body"}}},
		{Tenant: "plain", RawConfig: plain},
		{Tenant: "excluded", RawConfig: plain},
	} {
		bucket.objects["alerts/"+cfg.Tenant] = cfg.Encode()
	}
	h := r.OperatorHandler()
	want := `plain:
    template_files: {}
    alertmanager_config: |
        route:
          receiver: discard
        receivers:
        - name: discard
with-secrets:
    template_files: {}
    alertmanager_config: |
        # Alertmanager configuration redacted.
`
	for _, accept := range []string{"application/json", "text/html"} {
		w := operatorRequest(h, http.MethodGet, operatorPrefix+"configs?format=json", http.Header{"Accept": {accept}})
		if w.Code != 200 || w.Header().Get("Content-Type") != "application/yaml" || w.Body.String() != want {
			t.Fatalf("operator config: %d %q", w.Code, w.Body.String())
		}
	}

	for _, raw := range []string{
		plain + "# secret hidden in a comment\n",
		plain + "---\nsecret: value\n",
		"global: {smtp_auth_password: secret}\n" + plain,
		plain + "templates: ['/path/with/credentials']\n",
		strings.ReplaceAll(plain, "discard", "https://user:password@example.org"),
		"route: {receiver: &anchor discard}\nreceivers: [{name: *anchor}]\n",
	} {
		if safeOperatorConfig(raw) {
			t.Error("unsafe configuration passed the operator projection")
		}
	}
}

func TestOperatorConfigsInventoryAndErrors(t *testing.T) {
	secretErr := errors.New("https://user:password@example.org")
	list := func(context.Context) ([]string, error) {
		return []string{"known", "known", "z-missing", "invalid/id"}, nil
	}
	r, b := operatorFixture(t, &OperatorOptions{ListTenants: list})
	b.objects["alerts/known"] = (alertstore.Config{Tenant: "known"}).Encode()
	h := r.OperatorHandler()
	cfg := func() *httptest.ResponseRecorder {
		return operatorRequest(h, http.MethodGet, operatorPrefix+"configs", nil)
	}
	if w := cfg(); w.Code != 200 || strings.Count(w.Body.String(), "known:") != 1 {
		t.Fatalf("wildcard inventory: %d %q", w.Code, w.Body.String())
	}
	b.err = secretErr
	if w := cfg(); w.Code != 200 || w.Body.Len() != 0 {
		t.Fatalf("failed config read: %d %q", w.Code, w.Body.String())
	}
	r.operator.listTenants = func(context.Context) ([]string, error) { return nil, secretErr }
	if w := cfg(); w.Code != 500 || w.Body.String() != "error listing Alertmanager configurations\n" {
		t.Fatalf("failed inventory: %d %q", w.Code, w.Body.String())
	}
}
