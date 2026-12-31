package alertsapi

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
)

const exampleConfig = "# comment and whitespace stay in the object\nroute: {receiver: sink}\nreceivers: [{name: sink}]\n"

func testDocument(t *testing.T, raw string, files map[string]string) []byte {
	t.Helper()
	payload, err := json.Marshal(map[string]any{"alertmanager_config": raw, "template_files": files})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func requestConfig(h http.Handler, method, tenant string, body []byte, encoding string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, ConfigPath, bytes.NewReader(body))
	r.Header.Set(TenantHeader, tenant)
	r.Header.Set("Accept-Encoding", encoding)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

type configBucket map[string][]byte

func (b configBucket) Get(_ context.Context, key string) ([]byte, error) {
	data, ok := b[key]
	if !ok {
		return nil, alertstore.ErrNotFound
	}
	return bytes.Clone(data), nil
}

func (b configBucket) Put(_ context.Context, key string, data []byte) error {
	b[key] = bytes.Clone(data)
	return nil
}

func (b configBucket) Delete(_ context.Context, key string) error {
	delete(b, key)
	return nil
}

func TestConfigLifecycle(t *testing.T) {
	b := make(configBucket)
	store := alertstore.Store{Bucket: b}
	h := New(store, Limits{})
	tenant := "Tenant"
	raw := exampleConfig + "#" + strings.Repeat("x", 1600) + "\n"
	files := map[string]string{"title.tmpl": "{{ define \"title\" }}{{ tenantID }}{{ end }}\n"}
	payload := testDocument(t, raw, files)
	if posted := requestConfig(h, http.MethodPost, tenant, payload, ""); posted.Code != 201 || posted.Body.Len() != 0 {
		t.Fatalf("POST: %d %q", posted.Code, posted.Body)
	}
	key := "alerts/" + tenant
	backup, err := b.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := alertstore.DecodeConfig(backup)
	if err != nil || stored.RawConfig != raw || stored.Templates[0].Body != files["title.tmpl"] {
		t.Fatalf("stored object changed authors' bytes: %+v, %v", stored, err)
	}

	plain := requestConfig(h, http.MethodGet, tenant, nil, "")
	var document configDocument
	if err := yaml.Unmarshal(plain.Body.Bytes(), &document); err != nil || document.YAML != raw || document.Files["title.tmpl"] != files["title.tmpl"] {
		t.Fatalf("GET changed authored config or template: %v", err)
	}
	for _, coding := range []string{"gzip", "*", "gzip, identity;q=0"} {
		result := requestConfig(h, http.MethodGet, tenant, nil, coding)
		if result.Code != 200 || result.Header().Get("Content-Encoding") != "gzip" || result.Header().Get("Vary") != "Accept-Encoding" || result.Header().Get("Content-Type") != "application/yaml" {
			t.Fatalf("GET %q: %d %v", coding, result.Code, result.Header())
		}
		reader, err := gzip.NewReader(result.Body)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := io.ReadAll(reader)
		reader.Close()
		if err != nil || !bytes.Equal(decoded, plain.Body.Bytes()) {
			t.Fatalf("GET %q changed decoded body: %v", coding, err)
		}
	}
	isolated := requestConfig(h, http.MethodGet, "tenant", nil, "")
	if isolated.Code != 404 {
		t.Fatalf("cross-tenant GET: %d %q", isolated.Code, isolated.Body)
	}
	for range 2 {
		res := requestConfig(h, http.MethodDelete, tenant, nil, "")
		if res.Code != 200 || res.Body.Len() != 0 {
			t.Fatalf("DELETE: %d %q", res.Code, res.Body)
		}
	}
	if err := b.Put(context.Background(), key, backup); err != nil {
		t.Fatal(err)
	}
	if restored := requestConfig(h, http.MethodGet, tenant, nil, ""); restored.Code != 200 || restored.Body.String() != plain.Body.String() {
		t.Fatalf("backup restored different response: %d %q", restored.Code, restored.Body)
	}
}

func TestValidateConfig(t *testing.T) {
	parsed, err := ParseRuntimeConfig(exampleConfig)
	if err != nil || parsed.Route.Receiver != "sink" || parsed.Global == nil {
		t.Fatalf("minimal config did not receive Alertmanager defaults: %v", err)
	}
	tests := []struct {
		name  string
		raw   string
		files map[string]string
		want  string
	}{
		{name: "empty", want: "configuration provided is empty"},
		{name: "route", raw: "receivers: [{name: sink}]", want: "no routes provided"},
		{name: "tracing", raw: exampleConfig + "tracing: {}", want: "field tracing not found in type config.plain"},
		{name: "event recorder", raw: exampleConfig + "event_recorder: {}", want: "field event_recorder not found in type config.plain"},
		{name: "traversal in config", raw: exampleConfig + "templates: [../wrong]", want: "cannot contain any path"},
		{name: "traversal in upload", raw: exampleConfig, files: map[string]string{"../wrong": ""}, want: "cannot contain any path"},
		{name: "parent upload", raw: exampleConfig, files: map[string]string{"..": ""}, want: "escaping the per-tenant local directory"},
		{name: "template count", raw: exampleConfig, files: map[string]string{"a": "", "b": ""}, want: "too many templates"},
		{name: "template byte count", raw: exampleConfig, files: map[string]string{"a.tmpl": strings.Repeat("é", 9)}, want: "18 bytes"},
		{name: "template syntax", raw: exampleConfig, files: map[string]string{"a.tmpl": "{{ missing }}"}, want: "function \"missing\" not defined"},
		{name: "upstream file option", raw: "global:\n  smtp_auth_secret_file: ignored\n" + exampleConfig, want: "setting smtp_auth_secret_file is not allowed"},
		{name: "request bytes", raw: exampleConfig + "#" + strings.Repeat("x", 512), want: "limit: 512 bytes"},
	}
	s := alertstore.Store{Bucket: make(configBucket)}
	h := New(s, Limits{ConfigBytes: 512, TemplateCount: 1, TemplateBytes: 16})
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res := requestConfig(h, http.MethodPost, "Example", testDocument(t, tc.raw, tc.files), "")
			if res.Code != 400 || !strings.Contains(res.Body.String(), tc.want) {
				t.Fatalf("POST: %d %q, want %q", res.Code, res.Body, tc.want)
			}
		})
	}
	if _, err := s.GetConfig(context.Background(), "Example"); !errors.Is(err, alertstore.ErrNotFound) {
		t.Fatalf("invalid requests changed bucket: %v", err)
	}
}

func TestTenantHeader(t *testing.T) {
	h := New(alertstore.Store{Bucket: make(configBucket)}, Limits{})
	for _, tc := range []struct {
		id   string
		code int
		want string
	}{
		{"", 401, "no org id\n"},
		{"../example", 401, "tenant ID '../example' contains unsupported character '/'\n"},
		{"..", 401, "tenant ID is '.' or '..'\n"},
		{"Other|Example", 422, "too many tenant IDs present in the request. max: 1 actual: 2\n"},
		{"Example|", 422, "too many tenant IDs present in the request. max: 1 actual: 2\n"},
		{"Example|Example", 404, "alertmanager storage object not found\n"},
	} {
		res := requestConfig(h, http.MethodGet, tc.id, nil, "")
		if res.Code != tc.code || res.Body.String() != tc.want {
			t.Errorf("GET tenant %q: %d %q, want %d %q", tc.id, res.Code, res.Body, tc.code, tc.want)
		}
	}
}
