package rulesapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

type faultBucket struct {
	list, get, put, delete error
}

func (b faultBucket) List(context.Context, string) ([]string, error) {
	return []string{"rules/tenant/bnM=/Zw=="}, b.list
}

func (b faultBucket) Get(context.Context, string) ([]byte, error) { return nil, b.get }
func (b faultBucket) Put(context.Context, string, []byte) error   { return b.put }
func (b faultBucket) Delete(context.Context, string) error        { return b.delete }

type brokenBody struct{}

func (brokenBody) Read([]byte) (int, error) { return 0, errors.New("request body unavailable") }
func (brokenBody) Close() error             { return nil }

func TestStorageAndBodyErrors(t *testing.T) {
	failure := errors.New("bucket unavailable")
	const requestBody = "name: g\nrules: [{record: ok, expr: 'vector(1)'}]\n"
	const group = "/ns/g"
	const namespace = "/ns"
	const serverError = `{"status":"error","data":null,"errorType":"server_error","error":"bucket unavailable"}`
	for _, tc := range []struct {
		name, method, path string
		bucket             faultBucket
		body               io.Reader
		noLimits           bool
		code               int
		want               string
	}{
		{
			name: "list error", method: http.MethodGet, path: namespace,
			bucket: faultBucket{list: failure}, code: 400, want: "bucket unavailable\n",
		},
		{
			name: "load error", method: http.MethodGet, path: namespace,
			bucket: faultBucket{get: failure}, code: 400,
			want: "get rule group user=\"tenant\", namespace=\"ns\", name=\"g\": failed to get rule group bnM=/Zw==: bucket unavailable\n",
		},
		{
			name: "group get error", method: http.MethodGet, path: group,
			bucket: faultBucket{get: failure}, code: 400,
			want: "failed to get rule group bnM=/Zw==: bucket unavailable\n",
		},
		{
			name: "body error", method: http.MethodPost, path: namespace,
			body: brokenBody{}, code: 400, want: "request body unavailable\n",
		},
		{
			name: "quota list error", method: http.MethodPost, path: namespace,
			bucket: faultBucket{list: failure}, code: 500, want: "bucket unavailable\n",
		},
		{
			name: "upsert despite read error", method: http.MethodPost, path: namespace,
			bucket: faultBucket{get: failure}, noLimits: true, code: 202,
			want: `{"status":"success","data":null,"errorType":"","error":""}`,
		},
		{
			name: "write error", method: http.MethodPost, path: namespace,
			bucket: faultBucket{get: os.ErrNotExist, put: failure}, code: 500, want: "bucket unavailable\n",
		},
		{
			name: "object-specific throttle", method: http.MethodPost, path: namespace,
			bucket: faultBucket{get: os.ErrNotExist, put: rulestore.ErrMutationRateLimited}, code: 429,
			want: `{"status":"error","data":null,"errorType":"server_error","error":"per-rule group rate limit exceeded"}`,
		},
		{
			name: "group deletion backend miss", method: http.MethodDelete, path: group,
			bucket: faultBucket{delete: os.ErrNotExist}, code: 404, want: "group does not exist\n",
		},
		{
			name: "group deletion error", method: http.MethodDelete, path: group,
			bucket: faultBucket{delete: failure}, code: 500, want: serverError,
		},
		{
			name: "namespace deletion error", method: http.MethodDelete, path: namespace,
			bucket: faultBucket{delete: failure}, code: 500, want: serverError,
		},
		{
			name: "namespace listing error", method: http.MethodDelete, path: namespace,
			bucket: faultBucket{list: failure}, code: 500, want: serverError,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var opts Options
			if tc.noLimits {
				opts.Limits = func(string, string) Limits { return Limits{} }
			}
			body := tc.body
			if body == nil && tc.method == http.MethodPost {
				body = strings.NewReader(requestBody)
			}
			req := httptest.NewRequest(tc.method, Path+tc.path, body)
			req.Header.Set(TenantHeader, "tenant")
			res := httptest.NewRecorder()
			New(rulestore.Store{Bucket: tc.bucket}, opts).ServeHTTP(res, req)
			if res.Code != tc.code || res.Body.String() != tc.want {
				t.Fatalf("got %d %q, want %d %q", res.Code, res.Body.String(), tc.code, tc.want)
			}
		})
	}
}
