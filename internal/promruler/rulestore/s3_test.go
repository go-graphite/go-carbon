package rulestore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/go-graphite/go-carbon/internal/s3store"
)

// Run the actual AWS SDK protocol stack against an in-process transport.
type s3Transport func(*http.Request) (*http.Response, error)

func (f s3Transport) Do(r *http.Request) (*http.Response, error) { return f(r) }

const testBucket = "example-rules"

func testClient(t *testing.T, transport s3Transport) *s3.Client {
	t.Helper()
	client, err := s3store.NewClient(s3store.Config{
		Region: "us-east-1", Endpoint: "https://s3.example.invalid", PathStyle: true,
		Credentials: credentials.NewStaticCredentialsProvider("example", "example", ""),
		HTTPClient:  transport,
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func openTestS3(t *testing.T, transport s3Transport, prefix, cache string) *S3 {
	t.Helper()
	b, err := OpenS3(testClient(t, transport), testBucket, prefix, cache)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Error(err)
		}
	})
	return b
}

func s3Response(r *http.Request, status int, etag string, body []byte) *http.Response {
	h := make(http.Header)
	if etag != "" {
		h.Set("ETag", etag)
	}
	return &http.Response{
		StatusCode: status, Request: r, Header: h,
		ContentLength: int64(len(body)), Body: io.NopCloser(bytes.NewReader(body)),
	}
}

func s3Error(r *http.Request, status int, code string) *http.Response {
	return s3Response(r, status, "", []byte("<Error><Code>"+code+"</Code></Error>"))
}

func listPage(t *testing.T, r *http.Request, truncated bool, token string, keys ...string) *http.Response {
	t.Helper()
	type content struct{ Key string }
	var page struct {
		XMLName   xml.Name  `xml:"ListBucketResult"`
		Truncated bool      `xml:"IsTruncated"`
		Token     string    `xml:"NextContinuationToken,omitempty"`
		Contents  []content `xml:"Contents"`
	}
	page.Truncated, page.Token = truncated, token
	for _, key := range keys {
		page.Contents = append(page.Contents, content{key})
	}
	payload, err := xml.Marshal(page)
	if err != nil {
		t.Fatal(err)
	}
	return s3Response(r, http.StatusOK, "", payload)
}

func TestS3ListPagination(t *testing.T) {
	const prefix = "Root9/rules/example/"
	tokens := []string{"", "1 +/="}
	var calls int
	b := openTestS3(t, func(r *http.Request) (*http.Response, error) {
		q := r.URL.Query()
		if calls >= len(tokens) || r.Method != http.MethodGet ||
			r.URL.Path != "/"+testBucket || q.Get("prefix") != prefix ||
			q.Get("list-type") != "2" || q.Get("max-keys") != strconv.Itoa(s3PageSize) ||
			q.Get("continuation-token") != tokens[calls] {
			t.Fatalf("page %d: unexpected request %s %s", calls, r.Method, r.URL)
		}
		calls++
		if calls == 1 {
			return listPage(t, r, true, tokens[1], prefix+"bg==/YQ==", "Root9/rules/another/bg==/YQ=="), nil
		}
		return listPage(t, r, false, "", prefix+"bg==/Yg=="), nil
	}, "Root9", "")
	keys, err := (Store{Bucket: b}).ListKeys(t.Context(), "example", "")
	want := []Key{{Tenant: "example", Namespace: "n", Group: "a"}, {Tenant: "example", Namespace: "n", Group: "b"}}
	if err != nil || !reflect.DeepEqual(keys, want) || calls != 2 {
		t.Fatalf("keys = %v, %v, %d pages, want %v", keys, err, calls, want)
	}
}

func TestS3ListBounds(t *testing.T) {
	for _, tc := range []struct {
		name      string
		page      func(int) (bool, string)
		wantCalls int
		wantError string
	}{
		{"missing token", func(int) (bool, string) { return true, "" }, 1, "invalid continuation token"},
		{"token cycle", func(n int) (bool, string) { return true, strconv.Itoa(n % 2) }, 3, "invalid continuation token"},
		{"page limit", func(n int) (bool, string) { return true, strconv.Itoa(n) }, s3MaxPages, "listing exceeds"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls int
			b := openTestS3(t, func(r *http.Request) (*http.Response, error) {
				calls++
				more, token := tc.page(calls)
				return listPage(t, r, more, token, "rules/example/bg==/YQ=="), nil
			}, "", "")
			got, err := b.List(t.Context(), "rules/example/")
			if got != nil || err == nil || !strings.Contains(err.Error(), tc.wantError) || calls != tc.wantCalls {
				t.Fatalf("list = %v, %v, %d calls", got, err, calls)
			}
		})
	}
}

type s3Object struct {
	body []byte
	etag string
}

type ruleS3Backend struct {
	t           *testing.T
	objects     map[string]s3Object
	getTags     []string
	notModified int
	failGet     bool
}

func (f *ruleS3Backend) do(r *http.Request) (*http.Response, error) {
	f.t.Helper()
	prefix := "/" + testBucket
	switch r.Method {
	case http.MethodGet:
		if r.URL.Path == prefix {
			var keys []string
			for key := range f.objects {
				if strings.HasPrefix(key, r.URL.Query().Get("prefix")) {
					keys = append(keys, key)
				}
			}
			return listPage(f.t, r, false, "", keys...), nil
		}
		tag := r.Header.Get("If-None-Match")
		f.getTags = append(f.getTags, tag)
		if f.failGet {
			return s3Error(r, http.StatusForbidden, "AccessDenied"), nil
		}
		object, ok := f.objects[strings.TrimPrefix(r.URL.Path, prefix+"/")]
		if !ok {
			return s3Error(r, http.StatusNotFound, "NoSuchKey"), nil
		}
		if tag != "" && tag == object.etag {
			f.notModified++
			return s3Response(r, http.StatusNotModified, object.etag, nil), nil
		}
		return s3Response(r, http.StatusOK, object.etag, object.body), nil
	case http.MethodPut:
		defer r.Body.Close()
		body, err := io.ReadAll(r.Body)
		if err != nil {
			f.t.Fatal(err)
		}
		tag := fmt.Sprintf(`"%x"`, sha256.Sum256(body))
		f.objects[strings.TrimPrefix(r.URL.Path, prefix+"/")] = s3Object{body, tag}
		return s3Response(r, http.StatusOK, tag, nil), nil
	case http.MethodDelete:
		delete(f.objects, strings.TrimPrefix(r.URL.Path, prefix+"/"))
		return s3Response(r, http.StatusNoContent, "", nil), nil
	default:
		f.t.Fatalf("unexpected request %s %s", r.Method, r.URL)
		return nil, nil
	}
}

func TestS3RulesCacheAndMutations(t *testing.T) {
	f := &ruleS3Backend{t: t, objects: make(map[string]s3Object)}
	dir := t.TempDir()
	first := openTestS3(t, f.do, "Rules9", dir)
	reader := Store{Bucket: first}
	otherReader := Store{Bucket: openTestS3(t, f.do, "Rules9", t.TempDir())}
	writer := Store{Bucket: openTestS3(t, f.do, "Rules9", "")}
	key := Key{Tenant: "example", Namespace: "dir/é", Group: "../rule+?"}
	const local = "rules/example/ZGlyL8Op/Li4vcnVsZSs_"
	objectKey := "Rules9/" + local
	ctx := t.Context()
	want := Group{User: key.Tenant, Namespace: key.Namespace, Name: key.Group, Interval: 60 * time.Second}

	checkGet := func(store Store, tag string) {
		t.Helper()
		got, err := store.Get(ctx, key)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("GET = %+v, %v, want %+v", got, err, want)
		}
		if actual := f.getTags[len(f.getTags)-1]; actual != tag {
			t.Fatalf("If-None-Match = %q, want %q", actual, tag)
		}
	}
	put := func() string {
		t.Helper()
		if err := writer.Put(ctx, key, want); err != nil {
			t.Fatal(err)
		}
		saved := f.objects[objectKey]
		if !bytes.Equal(saved.body, Encode(want)) {
			t.Fatalf("wrong key or protobuf bytes: %v", f.objects)
		}
		return saved.etag
	}

	oldTag := put()
	checkGet(reader, "")
	checkGet(reader, oldTag)
	checkGet(otherReader, "")
	if f.notModified != 1 {
		t.Fatalf("304 responses = %d, want 1", f.notModified)
	}

	want.Interval *= 2
	newTag := put()
	checkGet(reader, oldTag)
	checkGet(otherReader, oldTag)
	checkGet(reader, newTag)
	if f.notModified != 2 {
		t.Fatalf("304 responses = %d, want 2", f.notModified)
	}

	f.failGet = true
	if _, err := reader.Get(ctx, key); err == nil || !strings.Contains(err.Error(), "AccessDenied") || errors.Is(err, ErrGroupNotFound) {
		t.Fatalf("warm cache with S3 denied: %v", err)
	}
	f.failGet = false
	if err := os.WriteFile(filepath.Join(dir, first.cacheName(local)), []byte("damaged cache entry"), 0o600); err != nil {
		t.Fatal(err)
	}
	checkGet(reader, "")
	checkGet(reader, newTag)
	groups, err := otherReader.List(ctx, key.Tenant, key.Namespace)
	if err != nil || len(groups) != 1 || !reflect.DeepEqual(groups[0], want) {
		t.Fatalf("listing after update = %+v, %v", groups, err)
	}

	if err := writer.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	if err := writer.Delete(ctx, key); err != nil {
		t.Fatalf("delete absent key: %v", err)
	}
	groups, err = reader.List(ctx, key.Tenant, "")
	if err != nil || len(groups) != 0 {
		t.Fatalf("listing after deletion = %+v, %v", groups, err)
	}
	for _, store := range []Store{reader, otherReader} {
		if _, err := store.Get(ctx, key); !errors.Is(err, ErrGroupNotFound) {
			t.Fatalf("GET after external deletion = %v", err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, first.cacheName(local))); !os.IsNotExist(err) {
		t.Fatalf("cache entry remains after authoritative miss: %v", err)
	}
}

func TestS3MalformedRuleAndPathIdentity(t *testing.T) {
	key := Key{Tenant: "example", Namespace: "n", Group: "a"}
	object, err := key.ObjectKey()
	if err != nil {
		t.Fatal(err)
	}
	f := &ruleS3Backend{t: t, objects: map[string]s3Object{
		object: {body: []byte{0xff}, etag: `"bad"`},
	}}
	store := Store{Bucket: openTestS3(t, f.do, "", t.TempDir())}
	for range 2 {
		if _, err := store.Get(t.Context(), key); err == nil || !strings.Contains(err.Error(), "failed to unmarshal") {
			t.Fatalf("malformed rule GET = %v", err)
		}
	}
	f.objects[object] = s3Object{body: Encode(Group{User: "other", Namespace: "n", Name: "a"}), etag: `"other"`}
	if got, err := store.List(t.Context(), "example", ""); got != nil || err == nil ||
		!strings.Contains(err.Error(), "mismatch between requested rule group and loaded rule group") {
		t.Fatalf("mixed identity list = %+v, %v", got, err)
	}
}

func TestS3CacheScope(t *testing.T) {
	key := "rules/example/bg==/YQ=="
	dir := t.TempDir()
	f := &ruleS3Backend{t: t, objects: map[string]s3Object{
		"A/" + key: {body: []byte("first"), etag: `"same"`},
		"B/" + key: {body: []byte("second"), etag: `"same"`},
	}}
	for _, want := range []struct{ prefix, body string }{{"A", "first"}, {"B", "second"}} {
		bucket := openTestS3(t, f.do, want.prefix, dir)
		body, err := bucket.Get(t.Context(), key)
		if err != nil || string(body) != want.body || f.getTags[len(f.getTags)-1] != "" {
			t.Fatalf("prefix %s GET = %q, %v, tags %v", want.prefix, body, err, f.getTags)
		}
	}
}

func TestS3Timeout(t *testing.T) {
	t.Run("operation deadline", func(t *testing.T) {
		b := openTestS3(t, func(r *http.Request) (*http.Response, error) {
			deadline, ok := r.Context().Deadline()
			if !ok || time.Until(deadline) > s3OpTimeout {
				t.Fatalf("S3 operation deadline = %v, %v", deadline, ok)
			}
			return listPage(t, r, false, ""), nil
		}, "", "")
		if _, err := b.List(t.Context(), "rules/"); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("caller timeout", func(t *testing.T) {
		b := openTestS3(t, func(r *http.Request) (*http.Response, error) {
			<-r.Context().Done()
			return nil, r.Context().Err()
		}, "", "")
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
		defer cancel()
		if _, err := b.Get(ctx, "rules/example/bg==/YQ=="); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("GET deadline = %v", err)
		}
	})
}

func TestS3InvalidPrefix(t *testing.T) {
	client := testClient(t, func(r *http.Request) (*http.Response, error) {
		t.Fatalf("unexpected request %s", r.URL)
		return nil, nil
	})
	dir := filepath.Join(t.TempDir(), "unused")
	for _, prefix := range []string{"a-b", "a/b", "té", "a..", "/"} {
		if b, err := OpenS3(client, testBucket, prefix, dir); err == nil {
			b.Close()
			t.Fatalf("accepted prefix %q", prefix)
		}
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("invalid prefix touched cache: %v", err)
	}
}
