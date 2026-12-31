package blockupload

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const fixtureID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
const anotherID = "01ARZ3NDEKTSV4RRFFQ69G5FAW"
const uploadTenantName = "allowed"

type testSink struct {
	mu        sync.Mutex
	published map[string]bool
	publish   func(context.Context, string, string) error
}

func (s *testSink) Published(tenant, id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.published[tenant+"/"+id]
}

func (s *testSink) Publish(ctx context.Context, tenant, dir string) error {
	if s.publish != nil {
		if err := s.publish(ctx, tenant, dir); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.published == nil {
		s.published = make(map[string]bool)
	}
	s.published[tenant+"/"+filepath.Base(dir)] = true
	return nil
}

func metadataBody() string {
	return fmt.Sprintf(`{"ulid":%q,"version":1,"minTime":86400000,"maxTime":86400100,
	"compaction":{"level":2},"thanos":{"files":[{"rel_path":"index","size_bytes":3},{"rel_path":"chunks/000001","size_bytes":4},{"rel_path":"meta.json"}]}}`, fixtureID)
}

func request(s *Server, tenant, id, action, body string) *httptest.ResponseRecorder {
	method := http.MethodPost
	if action == "check" {
		method = http.MethodGet
	}
	r := httptest.NewRequest(method, Path+id+"/"+action, strings.NewReader(body))
	r.Header.Set("X-Scope-OrgID", tenant)
	res := httptest.NewRecorder()
	s.ServeHTTP(res, r)
	return res
}

func expectResponse(t *testing.T, res *httptest.ResponseRecorder, status int, body, contentType string) {
	t.Helper()
	if res.Code != status || res.Body.String() != body || res.Header().Get("Content-Type") != contentType {
		t.Fatalf("got %d %q %q, want %d %q %q", res.Code, res.Body, res.Header().Get("Content-Type"), status, body, contentType)
	}
}

func TestUploadHTTPContract(t *testing.T) {
	s := New(t.TempDir(), blockRange, []string{uploadTenantName}, nil, &testSink{})
	t.Cleanup(s.Close)
	s.now = func() time.Time { return time.UnixMilli(2 * blockRange.Milliseconds()).UTC() }
	meta := metadataBody()
	const text = "text/plain; charset=utf-8"
	tests := []struct {
		name, tenant, id, action, request, response, contentType string
		status                                                   int
	}{
		{"missing tenant", "", fixtureID, "check", "", "no org id\n", text, 401},
		{"different tenant", "other", fixtureID, "check", "", "block upload is disabled\n", text, 400},
		{"invalid tenant", "bad/tenant", fixtureID, "check", "", "tenant ID 'bad/tenant' contains unsupported character '/'\n", text, 401},
		{"federated tenants", "allowed|other", fixtureID, "check", "", "too many tenant IDs present in the request. max: 1 actual: 2\n", text, 422},
		{"invalid id", uploadTenantName, "bad", "start", meta, "invalid block ID\n", text, 400},
		{"unknown block", uploadTenantName, fixtureID, "check", "", "block doesn't exist\n", text, 404},
		{"unknown route", uploadTenantName, fixtureID, "fetch", "", "404 page not found\n", text, 404},
		{"finish before start", uploadTenantName, fixtureID, "finish", "", "block upload not started\n", text, 404},
		{"malformed metadata", uploadTenantName, fixtureID, "start", "broken", "malformed request body\n", text, 400},
		{"malformed metadata id", uploadTenantName, fixtureID, "start", strings.Replace(meta, fixtureID, "broken", 1), "malformed request body\n", text, 400},
		{"meta too large", uploadTenantName, fixtureID, "start", strings.Repeat("x", maxMetaBytes+1), "The block metadata was too large (maximum size allowed is 1048576 bytes)\n", text, 413},
		{"meta version", uploadTenantName, fixtureID, "start", strings.Replace(meta, `"version":1`, `"version":2`, 1), "version must be 1\n", text, 400},
		{"unsupported label", uploadTenantName, fixtureID, "start", strings.Replace(meta, `"thanos":{`, `"thanos":{"labels":{"tenant":"other"},`, 1), "unsupported external label: tenant\n", text, 400},
		{"downsampled block", uploadTenantName, fixtureID, "start", strings.Replace(meta, `"thanos":{`, `"thanos":{"downsample":{"resolution":1},`, 1), "block contains downsampled data\n", text, 400},
		{"negative time", uploadTenantName, fixtureID, "start", strings.Replace(meta, "86400000", "-1", 1), "invalid minTime/maxTime: minTime=-1, maxTime=86400100\n", text, 400},
		{"future time", uploadTenantName, fixtureID, "start", strings.Replace(meta, "86400100", "172800001", 1), "block time(s) greater than the present: minTime=86400000 (1970-01-02T00:00:00Z), maxTime=172800001 (1970-01-03T00:00:00Z)\n", text, 400},
		{"beyond retention", uploadTenantName, fixtureID, "start", strings.NewReplacer("86400000", "0", "86400100", "1").Replace(meta), "block max time (1970-01-01 00:00:00.001 +0000 UTC) older than retention period\n", text, 422},
		{"wide range", uploadTenantName, fixtureID, "start", strings.NewReplacer("86400000", "86399999", "86400100", "172800000").Replace(meta), "block duration (1d1ms) is larger than max configured compactor time range (1d)\n", text, 422},
		{"zero width", uploadTenantName, anotherID, "start", strings.Replace(meta, "86400100", "86400000", 1), "", "", 200},
		{"negative compaction level", uploadTenantName, anotherID, "start", strings.Replace(meta, `"level":2`, `"level":-1`, 1), "", "", 200},
		{"reversed times", uploadTenantName, fixtureID, "start", strings.Replace(meta, "86400100", "86399999", 1), "invalid minTime/maxTime: minTime=86400000, maxTime=86399999\n", text, 400},
		{"crossing range", uploadTenantName, fixtureID, "start", strings.Replace(meta, "86400000", "86399999", 1), "block time range crosses boundary of configured compactor time range (1d)\n", text, 422},
		{"unknown metadata file", uploadTenantName, fixtureID, "start", strings.Replace(meta, `"index"`, `"other"`, 1), "file with invalid path: other\n", text, 400},
		{"invalid metadata file size", uploadTenantName, fixtureID, "start", strings.Replace(meta, `"size_bytes":3`, `"size_bytes":0`, 1), "file with invalid size: index\n", text, 400},
		{"different id and deprecated tenant", uploadTenantName, anotherID, "start", strings.Replace(meta, `"thanos":{`, `"thanos":{"labels":{"__org_id__":"other"},`, 1), "", "", 200},
		{"compaction level", uploadTenantName, fixtureID, "start", strings.Replace(meta, `"level":2`, `"level":9`, 1), "", "", 200},
		{"repeat start", uploadTenantName, fixtureID, "start", meta, "", "", 200},
		{"uploading", uploadTenantName, fixtureID, "check", "", `{"result":"uploading"}`, "application/json", 200},
		{"no file path", uploadTenantName, fixtureID, "files", "x", "missing or invalid file path\n", text, 400},
		{"meta file", uploadTenantName, fixtureID, "files?path=meta.json", "x", "meta.json is not allowed\n", text, 400},
		{"traversal", uploadTenantName, fixtureID, "files?path=../index", "x", "invalid path: \"../index\"\n", text, 400},
		{"invalid file", uploadTenantName, fixtureID, "files?path=extra", "x", "invalid path: \"extra\"\n", text, 400},
		{"file before start", uploadTenantName, "01ARZ3NDEKTSV4RRFFQ69G5FAX", "files?path=index", "x", "block upload not started\n", text, 404},
		{"unexpected file", uploadTenantName, fixtureID, "files?path=chunks/000002", "x", "unexpected file\n", text, 400},
		{"empty file", uploadTenantName, fixtureID, "files?path=index", "", "file cannot be empty\n", text, 400},
		{"size mismatch", uploadTenantName, fixtureID, "files?path=index", "x", "file size doesn't match meta.json\n", text, 400},
		{"index", uploadTenantName, fixtureID, "files?path=index", "idx", "", "", 200},
		{"chunk", uploadTenantName, fixtureID, "files?path=chunks/000001", "data", "", "", 200},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			expectResponse(t, request(s, tc.tenant, tc.id, tc.action, tc.request), tc.status, tc.response, tc.contentType)
		})
	}
	wrongMethod := httptest.NewRecorder()
	s.ServeHTTP(wrongMethod, httptest.NewRequest(http.MethodPost, Path+fixtureID+"/check", nil))
	expectResponse(t, wrongMethod, 405, "", "")
	// A mismatched streamed replacement leaves the complete staged object in place.
	r := httptest.NewRequest(http.MethodPost, Path+fixtureID+"/files?path=index", bytes.NewBufferString("oversized"))
	r.ContentLength = -1
	r.Header.Set("X-Scope-OrgID", uploadTenantName)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	expectResponse(t, w, 400, "file size doesn't match meta.json\n", text)
	data, err := os.ReadFile(filepath.Join(s.root, tenantDirectory(uploadTenantName), fixtureID, "index"))
	if err != nil || string(data) != "idx" {
		t.Fatalf("staged index changed: %q, %v", data, err)
	}
	m, err := readStagedMetadata(filepath.Join(s.root, tenantDirectory(uploadTenantName), anotherID))
	if err != nil || m.ULID.String() != anotherID || len(m.Thanos.Labels) != 0 {
		t.Fatalf("metadata was not sanitized: %+v, %v", m, err)
	}
}

func TestUploadResumeAcceptedFinish(t *testing.T) {
	root := t.TempDir()
	started := make(chan struct{})
	first := &testSink{publish: func(ctx context.Context, _, _ string) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}}
	s := New(root, 0, []string{uploadTenantName}, nil, first)
	t.Cleanup(s.Close)
	for _, call := range []struct{ action, body string }{
		{"start", metadataBody()}, {"files?path=index", "idx"}, {"files?path=chunks/000001", "data"}, {"finish", ""},
	} {
		expectResponse(t, request(s, uploadTenantName, fixtureID, call.action, call.body), 200, "", "")
	}
	select {
	case <-started:
	case <-t.Context().Done():
		t.Fatal("validation did not start")
	}
	expectResponse(t, request(s, uploadTenantName, fixtureID, "check", ""), 200, `{"result":"validating"}`, "application/json")
	if first.Published(uploadTenantName, fixtureID) {
		t.Fatal("uncommitted upload was published")
	}
	s.Close()
	second := &testSink{}
	restarted := New(root, 0, []string{uploadTenantName}, nil, second)
	t.Cleanup(restarted.Close)
	if err := restarted.Resume(); err != nil {
		t.Fatal(err)
	}
	restarted.worker.Wait()
	expectResponse(t, request(restarted, uploadTenantName, fixtureID, "check", ""), 200, `{"result":"complete"}`, "application/json")
	expectResponse(t, request(restarted, uploadTenantName, fixtureID, "finish", ""), 409, "block already exists\n", "text/plain; charset=utf-8")
}

func TestUploadMissingObjectFailsAndPersists(t *testing.T) {
	root := t.TempDir()
	sink := &testSink{}
	s := New(root, 0, []string{uploadTenantName}, nil, sink)
	t.Cleanup(s.Close)
	expectResponse(t, request(s, uploadTenantName, fixtureID, "start", metadataBody()), 200, "", "")
	expectResponse(t, request(s, uploadTenantName, fixtureID, "finish", ""), 200, "", "")
	s.worker.Wait()
	s.Close()

	restarted := New(root, 0, []string{uploadTenantName}, nil, sink)
	defer restarted.Close()
	if err := restarted.Resume(); err != nil {
		t.Fatal(err)
	}
	res := request(restarted, uploadTenantName, fixtureID, "check", "")
	var state result
	if err := json.Unmarshal(res.Body.Bytes(), &state); res.Code != 200 || err != nil ||
		state.Result != stateFailed || !strings.HasPrefix(state.Error, "failed to stat index: ") || sink.Published(uploadTenantName, fixtureID) {
		t.Fatalf("unexpected failure state: %d %s", res.Code, res.Body)
	}
	expectResponse(t, request(restarted, uploadTenantName, fixtureID, "finish", ""), 400, "block validation failed\n", "text/plain; charset=utf-8")
}

func TestUploadFailureKeepsValidationSlot(t *testing.T) {
	validationStarted := make(chan struct{})
	reject := make(chan struct{})
	sink := &testSink{publish: func(ctx context.Context, _, _ string) error {
		close(validationStarted)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-reject:
			return errors.New("bad block")
		}
	}}
	s := New(t.TempDir(), 0, []string{uploadTenantName}, nil, sink)
	t.Cleanup(s.Close)
	for _, id := range []string{fixtureID, anotherID} {
		expectResponse(t, request(s, uploadTenantName, id, "start", metadataBody()), 200, "", "")
	}
	expectResponse(t, request(s, uploadTenantName, fixtureID, "files?path=index", "idx"), 200, "", "")
	expectResponse(t, request(s, uploadTenantName, fixtureID, "files?path=chunks/000001", "data"), 200, "", "")
	expectResponse(t, request(s, uploadTenantName, fixtureID, "finish", ""), 200, "", "")
	select {
	case <-validationStarted:
	case <-t.Context().Done():
		t.Fatal("validation did not start")
	}
	marker := filepath.Join(s.root, tenantDirectory(uploadTenantName), fixtureID, "validation-error")
	if err := os.Mkdir(marker, 0700); err != nil {
		t.Fatal(err)
	}
	close(reject)
	expectResponse(t, request(s, uploadTenantName, fixtureID, "check", ""), 200, `{"result":"validating"}`, "application/json")
	expectResponse(t, request(s, uploadTenantName, anotherID, "finish", ""), 429,
		"too many block upload validations in progress, limit is 1\n", "text/plain; charset=utf-8")
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	s.worker.Wait()
	expectResponse(t, request(s, uploadTenantName, fixtureID, "check", ""), 200,
		`{"result":"failed","error":"bad block"}`, "application/json")
}

func TestUploadCutover(t *testing.T) {
	s := New(t.TempDir(), 0, []string{uploadTenantName}, map[string]int64{uploadTenantName: 86400001}, &testSink{})
	t.Cleanup(s.Close)
	expectResponse(t, request(s, uploadTenantName, fixtureID, "start", metadataBody()), 422,
		"block starts before the writable tenant cutover\n", "text/plain; charset=utf-8")
}
