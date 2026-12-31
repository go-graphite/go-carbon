package rulesapi

import (
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

func TestConfigCRUD(t *testing.T) {
	bucket, err := rulestore.OpenFilesystem(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bucket.Close() })
	handler := New(rulestore.Store{Bucket: bucket}, Options{})

	const (
		ns       = Path + "/a%2Fb%25"
		group    = ns + "/g%2Fname"
		second   = Path + "/z"
		input    = "name: g/name\nrules: [{record: sample, expr: 'vector(1)'}]\n"
		yaml     = "name: g/name\nrules:\n    - record: sample\n      expr: vector(1)\n"
		list     = "a/b%:\n    - name: g/name\n      rules:\n        - record: sample\n          expr: vector(1)\n"
		last     = "name: last\nrules: [{record: sample, expr: 'vector(1)'}]\n"
		lastList = "z:\n    - name: last\n      rules:\n        - record: sample\n          expr: vector(1)\n"
		accepted = `{"status":"success","data":null,"errorType":"","error":""}`
	)
	for _, tc := range []struct {
		method, path, input string
		code                int
		want                string
	}{
		{http.MethodGet, Path, "", 200, "{}\n"},
		{http.MethodPost, second, last, 202, accepted},
		{http.MethodPost, ns, input, 202, accepted},
		{http.MethodGet, group, "", 200, yaml},
		{http.MethodGet, ns, "", 200, list},
		{http.MethodGet, Path, "", 200, list + lastList},
		{http.MethodPost, Path, input, 405, ""},
		{http.MethodDelete, Path, "", 405, ""},
		{http.MethodHead, Path, "", 405, ""},
		{http.MethodPut, ns, input, 405, ""},
		{http.MethodPost, group, input, 405, ""},
		{http.MethodOptions, group, "", 405, ""},
		{http.MethodGet, Path + "/", "", 404, "404 page not found\n"},
		{http.MethodGet, Path + "/%2E%2E", "", 200, "{}\n"},
		{http.MethodDelete, group, "", 202, accepted},
		{http.MethodGet, group, "", 404, "group does not exist\n"},
		{http.MethodDelete, group, "", 202, accepted},
		{http.MethodDelete, ns, "", 404, "group namespace does not exist\n"},
		{http.MethodDelete, second, "", 202, accepted},
		{http.MethodGet, Path, "", 200, "{}\n"},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.input))
			req.Header.Set(TenantHeader, "tenant")
			res := httptest.NewRecorder()
			handler.ServeHTTP(res, req)
			if res.Code != tc.code || res.Body.String() != tc.want {
				t.Fatalf("got %d %q, want %d %q", res.Code, res.Body.String(), tc.code, tc.want)
			}
		})
	}
}

func TestConfigLimitsAndUnreadableReplacement(t *testing.T) {
	bucket, err := rulestore.OpenFilesystem(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bucket.Close() })
	opts := Options{
		Limits: func(string, string) Limits {
			return Limits{MaxGroups: 2, MaxRules: 1, MinInterval: time.Minute}
		},
	}
	handler := New(rulestore.Store{Bucket: bucket}, opts)
	const groupPath = Path + "/ns"
	const validRule = "  - {record: sample, expr: 'vector(1)'}\n"
	const input = "name: g\nrules:\n" + validRule

	key, err := (rulestore.Key{Tenant: "tenant", Namespace: "ns", Group: "g"}).ObjectKey()
	if err != nil {
		t.Fatal(err)
	}
	if err := bucket.Put(t.Context(), key, []byte{0x0a, 0x04, 'a'}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, path, input string
		code                int
		want                string
	}{
		{"GET", groupPath + "/g", "", 400, "failed to unmarshal rule group bnM=/Zw==: unexpected EOF\n"},
		{"POST", groupPath, input, 202, `{"status":"success","data":null,"errorType":"","error":""}`},
		{"GET", groupPath + "/g", "", 200, "name: g\nrules:\n    - record: sample\n      expr: vector(1)\n"},
		{"POST", groupPath, input + validRule, 400, "per-user rules per rule group limit (limit: 1 actual: 2) exceeded\n"},
		{"POST", groupPath, input + "interval: 30s\n", 400, "per-user minimum rule evaluation interval limit (limit: 1m actual: 30s) exceeded\n"},
		{"POST", Path + "/other", strings.Replace(input, "name: g", "name: h", 1), 202, `{"status":"success","data":null,"errorType":"","error":""}`},
		{"POST", groupPath, input, 400, "per-user rule groups limit (limit: 2 actual: 3) exceeded\n"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.input))
		req.Header.Set(TenantHeader, "tenant")
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != tc.code || res.Body.String() != tc.want {
			t.Errorf("%s %s: got %d %q, want %d %q", tc.method, tc.path, res.Code, res.Body.String(), tc.code, tc.want)
		}
	}
}

func TestConfigCompression(t *testing.T) {
	handler := New(rulestore.Store{Bucket: faultBucket{}}, Options{})
	for _, tc := range []struct {
		encoding string
		gzip     bool
	}{
		{"gzip", false},
		{"gzip, identity;q=0", true},
		{"*;q=1, identity;q=0", true},
		{"gzip;q=0, *;q=1", false},
	} {
		t.Run(tc.encoding, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, Path, nil)
			req.Header.Set(TenantHeader, "empty")
			req.Header.Set("Accept-Encoding", tc.encoding)
			res := httptest.NewRecorder()
			handler.ServeHTTP(res, req)
			if res.Code != 200 || res.Header().Get("Vary") != "Accept-Encoding" ||
				(res.Header().Get("Content-Encoding") == "gzip") != tc.gzip {
				t.Fatalf("status = %d, headers = %v", res.Code, res.Header())
			}
			var body io.Reader = res.Body
			if tc.gzip {
				reader, err := gzip.NewReader(body)
				if err != nil {
					t.Fatal(err)
				}
				defer reader.Close()
				body = reader
			}
			got, err := io.ReadAll(body)
			if err != nil || string(got) != "{}\n" {
				t.Fatalf("entity = %q, %v", got, err)
			}
		})
	}
}
