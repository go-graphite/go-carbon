package amruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/alertmanager/cluster/clusterpb"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertsapi"
	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
)

const apiPrefix = Prefix + "/api/v2"
const simpleConfig = `route: {receiver: main}
receivers:
  - name: main
`

func runtimeFixture(t *testing.T, shadow string) (*Runtime, alertstore.Store) {
	t.Helper()
	return runtimeFixtureFor(t, shadow, []string{"main", "other", "broken"})
}

func runtimeFixtureFor(t *testing.T, shadow string, allowlist []string) (*Runtime, alertstore.Store) {
	t.Helper()
	bucket, err := alertstore.OpenFilesystem(t.TempDir(), true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bucket.Close() })
	store := alertstore.Store{Bucket: bucket}
	r, err := New(Options{
		Store: store, Tenants: allowlist, AllTenants: allowlist == nil,
		ExternalURL:   &url.URL{Scheme: "http", Host: "127.0.0.1:8080", Path: Prefix},
		ShadowAddress: shadow, PollInterval: time.Hour,
		PersistInterval: time.Hour, Retention: 120 * time.Hour,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return r, store
}

func configure(t *testing.T, store alertstore.Store, tenant, raw string) {
	t.Helper()
	if err := store.PutConfig(t.Context(), alertstore.Config{Tenant: tenant, RawConfig: raw}); err != nil {
		t.Fatal(err)
	}
}

func exchange(t *testing.T, h http.Handler, tenant, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var data []byte
	if body != nil {
		var err error
		data, err = json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, path, bytes.NewReader(data))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(alertsapi.TenantHeader, tenant)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func expectHTTP(t *testing.T, h http.Handler, tenant, method, path string, body any, code int) string {
	t.Helper()
	rec := exchange(t, h, tenant, method, path, body)
	if rec.Code != code {
		t.Fatalf("%s %s [%s]: got %d %s, want %d", method, path, tenant, rec.Code, rec.Body, code)
	}
	return rec.Body.String()
}

func TestTenantLifecycle(t *testing.T) {
	// All runtime goroutines belong to the bubble. Returning from this test
	// also verifies that dispatch, inhibition and provider workers terminate.
	synctest.Test(t, func(t *testing.T) {
		r, store := runtimeFixture(t, "")
		h := r.Handler(alertsapi.Limits{})
		expectHTTP(t, h, "", "GET", "/ready", nil, http.StatusUnauthorized)
		expectHTTP(t, h, "excluded", "GET", apiPrefix+"/status", nil, http.StatusPreconditionFailed)
		expectHTTP(t, h, "excluded", "POST", alertsapi.ConfigPath, map[string]string{"alertmanager_config": simpleConfig}, http.StatusPreconditionFailed)
		expectHTTP(t, h, "main", "GET", "/ready", nil, http.StatusServiceUnavailable)
		expectHTTP(t, h, "main", "GET", apiPrefix+"/status", nil, http.StatusOK)

		configure(t, store, "main", simpleConfig)
		r.reconcile(t.Context())
		expectHTTP(t, h, "main", "GET", "/ready", nil, http.StatusOK)
		expectHTTP(t, h, "other", "GET", "/ready", nil, http.StatusServiceUnavailable)
		expectHTTP(t, h, "main", "GET", apiPrefix+"/receivers", nil, http.StatusOK)
		expectHTTP(t, h, "main", "POST", apiPrefix+"/receivers", nil, http.StatusNotFound)
		redirect := exchange(t, h, "main", "GET", Prefix, nil)
		if redirect.Code != http.StatusMovedPermanently || redirect.Header().Get("Location") != Prefix+"/" {
			t.Fatalf("unexpected redirect: %d %s", redirect.Code, redirect.Header())
		}
		redirect = exchange(t, h, "main", "GET", apiPrefix+"?probe=1", nil)
		if redirect.Code != http.StatusMovedPermanently || redirect.Header().Get("Location") != apiPrefix+"/?probe=1" {
			t.Fatalf("unexpected API redirect: %d %s", redirect.Code, redirect.Header())
		}

		configure(t, store, "main", "invalid: yaml")
		r.reconcile(t.Context())
		got := expectHTTP(t, h, "main", "GET", apiPrefix+"/receivers", nil, http.StatusOK)
		if !strings.Contains(got, `"main"`) {
			t.Fatalf("invalid reload replaced live config: %s", got)
		}
		configure(t, store, "main", strings.ReplaceAll(simpleConfig, "main", "second"))
		r.reconcile(t.Context())
		got = expectHTTP(t, h, "main", "GET", apiPrefix+"/receivers", nil, http.StatusOK)
		if !strings.Contains(got, `"second"`) {
			t.Fatalf("reload did not change receiver: %s", got)
		}

		if err := store.PutCheckpoint(t.Context(), "main", alertstore.Checkpoint{State: new(clusterpb.FullState)}); err != nil {
			t.Fatal(err)
		}
		if err := store.DeleteConfig(t.Context(), "main"); err != nil {
			t.Fatal(err)
		}
		r.reconcile(t.Context())
		expectHTTP(t, h, "main", "GET", "/ready", nil, http.StatusServiceUnavailable)
		if _, err := store.GetFullState(t.Context(), "main"); !errors.Is(err, alertstore.ErrNotFound) {
			t.Fatalf("removed tenant checkpoint: %v", err)
		}
		expectHTTP(t, h, "main", "GET", apiPrefix+"/status", nil, http.StatusOK)
	})
}

func TestAllTenantFallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, store := runtimeFixtureFor(t, "", nil)
		h := r.Handler(alertsapi.Limits{})
		const id = "unlisted"
		expectHTTP(t, h, "", "GET", "/ready", nil, http.StatusOK)
		expectHTTP(t, h, id, "GET", alertsapi.ConfigPath, nil, http.StatusNotFound)
		expectHTTP(t, h, id, "GET", Prefix+"/-/ready", nil, http.StatusOK)
		if got := expectHTTP(t, h, id, "GET", apiPrefix+"/receivers", nil, http.StatusOK); got != "[{\"name\":\"empty-receiver\"}]\n" {
			t.Fatalf("fallback receivers: %q", got)
		}
		if got := expectHTTP(t, h, id, "GET", alertsapi.ConfigPath, nil, http.StatusOK); got != "template_files: {}\nalertmanager_config: \"\"\n" {
			t.Fatalf("fallback config marker: %q", got)
		}
		alert := map[string]any{"labels": map[string]string{"alertname": "Fallback"}}
		expectHTTP(t, h, id, "POST", apiPrefix+"/alerts", []any{alert}, http.StatusOK)
		if got := expectHTTP(t, h, id, "GET", apiPrefix+"/alerts", nil, http.StatusOK); !strings.Contains(got, "Fallback") || !strings.Contains(got, `"state":"unprocessed"`) {
			t.Fatalf("fallback did not retain the unprocessed alert: %s", got)
		}
		if got := expectHTTP(t, h, "new-tenant", "GET", apiPrefix+"/alerts", nil, http.StatusOK); got != "[]" {
			t.Fatalf("fallback tenant saw another tenant's alert: %s", got)
		}
		if got := expectHTTP(t, h, id, "GET", Prefix+"/", nil, http.StatusOK); !strings.Contains(got, `src="script.js"`) {
			t.Fatalf("missing UI entry point: %q", got)
		}
		expectHTTP(t, h, id, "GET", Prefix+"/script.js", nil, http.StatusOK)
		expectHTTP(t, h, "", "GET", Prefix+"/script.js", nil, http.StatusUnauthorized)
		if err := r.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, err := store.GetCheckpoint(t.Context(), id); err != nil {
			t.Fatalf("read fallback checkpoint: %v", err)
		}
	})
}

func silenceBody(clock time.Time, name string) map[string]any {
	return map[string]any{
		"matchers": []map[string]any{{"name": "alertname", "value": name, "isRegex": false, "isEqual": true}},
		"startsAt": clock.Add(-time.Minute), "endsAt": clock.Add(time.Hour), "comment": "test", "createdBy": "test",
	}
}

func alertBody(clock time.Time, name string) map[string]any {
	return map[string]any{
		"labels":   map[string]string{"alertname": name, "environment": "test"},
		"startsAt": clock.Add(-time.Minute), "endsAt": clock.Add(time.Hour),
	}
}

func TestTenantCheckpointAndInhibition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, store := runtimeFixture(t, "")
		h := r.Handler(alertsapi.Limits{})
		configure(t, store, "main", strings.Replace(simpleConfig, "receiver: main}", "receiver: main, group_by: [alertname], group_wait: 0s}", 1)+`inhibit_rules:
  - source_matchers: ['alertname="Source"']
    target_matchers: ['alertname=~"Target.+"']
    equal: [environment]
`)
		configure(t, store, "other", simpleConfig)
		configure(t, store, "broken", simpleConfig)
		if err := store.Bucket.Put(t.Context(), "alertmanager/broken/fullstate", []byte{0xff}); err != nil {
			t.Fatal(err)
		}
		r.reconcile(t.Context())
		for _, tenant := range []string{"main", "other", "broken"} {
			expectHTTP(t, h, tenant, "GET", "/ready", nil, http.StatusOK)
		}
		expectHTTP(t, h, "broken", "GET", apiPrefix+"/silences", nil, http.StatusOK)
		clock := time.Now()
		result := expectHTTP(t, h, "main", "POST", apiPrefix+"/silences", silenceBody(clock, "Quiet"), http.StatusOK)
		var created struct{ SilenceID string }
		if err := json.Unmarshal([]byte(result), &created); err != nil || created.SilenceID == "" {
			t.Fatalf("silence create: %s (%v)", result, err)
		}
		silencePath := apiPrefix + "/silence/" + created.SilenceID
		before := expectHTTP(t, h, "main", "GET", silencePath, nil, http.StatusOK)
		expectHTTP(t, h, "other", "GET", silencePath, nil, http.StatusNotFound)

		expectHTTP(t, h, "main", "POST", apiPrefix+"/alerts", []any{alertBody(clock, "Source")}, http.StatusOK)
		synctest.Wait()
		expectHTTP(t, h, "main", "POST", apiPrefix+"/alerts", []any{alertBody(clock, "TargetA"), alertBody(clock, "Quiet")}, http.StatusOK)
		synctest.Wait()
		filter := url.Values{"filter": {`alertname=~"Target.+|Quiet"`}}.Encode()
		got := expectHTTP(t, h, "main", "GET", apiPrefix+"/alerts?"+filter, nil, http.StatusOK)
		var alerts []struct {
			Labels map[string]string
			Status struct {
				InhibitedBy []string
				SilencedBy  []string
			}
		}
		if err := json.Unmarshal([]byte(got), &alerts); err != nil || len(alerts) != 2 {
			t.Fatalf("unexpected filtered alerts: %s (%v)", got, err)
		}
		for _, alert := range alerts {
			switch alert.Labels["alertname"] {
			case "TargetA":
				if len(alert.Status.InhibitedBy) != 1 || len(alert.Status.SilencedBy) != 0 {
					t.Fatalf("target inhibition: %+v", alert)
				}
			case "Quiet":
				if len(alert.Status.SilencedBy) != 1 || alert.Status.SilencedBy[0] != created.SilenceID {
					t.Fatalf("quiet silence: %+v", alert)
				}
			default:
				t.Fatalf("unexpected alert: %+v", alert)
			}
		}
		expectHTTP(t, h, "other", "GET", apiPrefix+"/alerts", nil, http.StatusOK)
		if got := expectHTTP(t, h, "other", "GET", apiPrefix+"/alerts/groups", nil, http.StatusOK); got != "[]" {
			t.Fatalf("tenant groups leaked: %s", got)
		}

		if err := r.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		checkpoint, err := store.GetFullState(t.Context(), "main")
		if err != nil {
			t.Fatal(err)
		}
		summary, err := alertsapi.InspectState(checkpoint, "main", clock)
		if err != nil || summary.Silences.Retained != 1 || summary.Parts != 2 {
			t.Fatalf("shutdown checkpoint: %+v (%v)", summary, err)
		}
		r.reconcile(t.Context())
		if after := expectHTTP(t, h, "main", "GET", silencePath, nil, http.StatusOK); before != after {
			t.Fatalf("silence changed after restore: %s, %s", before, after)
		}
		expectHTTP(t, h, "main", "DELETE", silencePath, nil, http.StatusOK)
	})
}

func TestShadowWebhook(t *testing.T) {
	type delivery struct {
		URI, Authorization string
		Payload            map[string]json.RawMessage
	}
	deliveries := make(chan delivery, 1)
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		got := delivery{URI: req.URL.RequestURI(), Authorization: req.Header.Get("Authorization")}
		if err := json.NewDecoder(req.Body).Decode(&got.Payload); err != nil {
			t.Error(err)
		}
		deliveries <- got
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(sink.Close)
	shadow := strings.TrimPrefix(sink.URL, "http://")
	r, store := runtimeFixture(t, shadow)
	h := r.Handler(alertsapi.Limits{})
	raw := fmt.Sprintf(`route: {receiver: main, group_wait: 0s}
templates: ["*.tmpl"]
receivers:
  - name: main
    webhook_configs:
      - url: '%s/notify?tenant={{ template "tenant" . }}'
        http_config:
          basic_auth: {username: ignored, password: ignored}
`, sink.URL)
	if err := store.PutConfig(t.Context(), alertstore.Config{
		Tenant: "main", RawConfig: raw,
		Templates: []alertstore.Template{{Name: "tenant.tmpl", Body: `{{ define "tenant" }}{{ tenantID }}{{ end }}`}},
	}); err != nil {
		t.Fatal(err)
	}
	r.reconcile(t.Context())
	expectHTTP(t, h, "main", "POST", apiPrefix+"/alerts", []any{alertBody(time.Now(), "Test")}, http.StatusOK)
	select {
	case got := <-deliveries:
		if got.URI != "/notify?tenant=main" || got.Authorization != "" ||
			string(got.Payload["receiver"]) != `"main"` || got.Payload["notification_reason"] != nil {
			t.Fatalf("shadow delivery: %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("shadow delivery did not arrive")
	}
}
