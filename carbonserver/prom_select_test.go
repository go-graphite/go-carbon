package carbonserver

import (
	"bytes"
	"context"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
)

func TestClassicRoutesWithoutPromReadOnly(t *testing.T) {
	// Compare the registrations with the classic listener's public routes,
	// including the absence of the opt-in endpoints.
	routes := []string{
		"/_internal/capabilities/", "/metrics/find/", "/metrics/list/",
		"/metrics/list_query/", "/metrics/namespace-hashes/", "/metrics/details/",
		"/render/", "/info/", "/forcescan", "/admin/quota", "/admin/info", "/robots.txt",
	}
	l := NewCarbonserverListener(nil)
	mux := l.newHTTPMux()
	for _, path := range routes {
		if _, got := mux.Handler(httptest.NewRequest(http.MethodGet, path, nil)); got != path {
			t.Errorf("classic route %q = %q", path, got)
		}
	}
	for _, path := range []string{promSelectPath, promLabelsPath, promLabelValuesPath, promCachePath, "/ready"} {
		if _, got := mux.Handler(httptest.NewRequest(http.MethodPost, path, nil)); got != "" {
			t.Errorf("classic listener registered %q", got)
		}
	}
	l.SetPromParts(new(prompart.Reader))
	mux = l.newHTTPMux()
	for _, path := range routes {
		if _, got := mux.Handler(httptest.NewRequest(http.MethodGet, path, nil)); got != "" {
			t.Errorf("read-only listener registered classic route %q", got)
		}
	}
	for _, path := range []string{promSelectPath, promLabelsPath, promLabelValuesPath, promCachePath} {
		if _, got := mux.Handler(httptest.NewRequest(http.MethodPost, path, nil)); got != path {
			t.Errorf("read-only listener did not register %q", path)
		}
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if w.Code != http.StatusOK {
		t.Errorf("read-only readiness returned %d", w.Code)
	}
}

func TestPromSelectInvalidRequest(t *testing.T) {
	l := NewCarbonserverListener(nil)
	l.SetPromParts(new(prompart.Reader))
	mux := l.newHTTPMux()
	body, err := hex.DecodeString("0801120464656d6f20002800")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, tenant string
		body           []byte
		status         int
	}{
		{http.MethodGet, "", nil, http.StatusMethodNotAllowed},
		{http.MethodPost, "", []byte{8, 2}, http.StatusBadRequest},
		{http.MethodPost, "other", body, http.StatusBadRequest},
		{http.MethodPost, "demo", body, http.StatusInternalServerError},
	} {
		req := httptest.NewRequest(tc.method, promSelectPath, bytes.NewReader(tc.body))
		if tc.tenant != "" {
			req.Header.Set("X-Scope-OrgID", tc.tenant)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Errorf("%s %q = %d, want %d", tc.method, w.Body, w.Code, tc.status)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	w := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, promSelectPath, bytes.NewReader(body))
	mux.ServeHTTP(w, req)
	if w.Body.Len() != 0 || w.Header().Get("Content-Type") != "" {
		t.Fatal("canceled select published a response")
	}
}

func TestPromDiscoveryRequestErrors(t *testing.T) {
	listener := NewCarbonserverListener(nil)
	listener.SetPromParts(new(prompart.Reader))
	mux := listener.newHTTPMux()
	body, err := hex.DecodeString("0801120464656d6f20002800")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path       string
		tenant     string
		deadline   bool
		wantStatus int
		wantBody   string
	}{
		{promLabelValuesPath, "", false, http.StatusBadRequest, "label required\n"},
		{promLabelsPath, "other", false, http.StatusBadRequest, "tenant header and select request disagree\n"},
		{promLabelsPath, "", true, http.StatusGatewayTimeout, "per-tenant limit exceeded: query_timeout (limit: request deadline)\n"},
		{promSelectPath, "", true, http.StatusGatewayTimeout, "per-tenant limit exceeded: query_timeout (limit: request deadline)\n"},
	} {
		ctx := t.Context()
		if tc.deadline {
			bounded, cancel := context.WithDeadline(ctx, time.Time{})
			defer cancel()
			ctx = bounded
		}
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, tc.path, bytes.NewReader(body))
		if tc.tenant != "" {
			r.Header.Set("X-Scope-OrgID", tc.tenant)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != tc.wantStatus || w.Body.String() != tc.wantBody {
			t.Errorf("%s returned %d %q, want %d %q", tc.path, w.Code, w.Body, tc.wantStatus, tc.wantBody)
		}
	}
}
