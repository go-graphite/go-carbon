package alertstore

import (
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"

	"github.com/go-graphite/go-carbon/internal/s3store"
)

func TestS3ConditionalCheckpointAndOwner(t *testing.T) {
	type object struct {
		body []byte
		tag  string
	}
	var mu sync.Mutex
	objects := map[string]object{}
	putStatuses := map[int]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		key := req.URL.Path
		if key != "/am-bucket/pref/alertmanager/test/checkpoint-owner" && key != "/am-bucket/pref/alertmanager/test/fullstate" {
			t.Errorf("unexpected S3 key %q", key)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		current, found := objects[key]
		switch req.Method {
		case http.MethodGet:
			if !found {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("ETag", current.tag)
			_, _ = w.Write(current.body)
		case http.MethodPut:
			match, noneMatch := req.Header.Get("If-Match"), req.Header.Get("If-None-Match")
			if (match == "" && noneMatch != "*") || (match != "" && noneMatch != "") {
				t.Errorf("write missing a single conditional header: If-Match=%q, If-None-Match=%q", match, noneMatch)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if (noneMatch == "*" && found) || (match != "" && (!found || current.tag != match)) {
				putStatuses[http.StatusPreconditionFailed]++
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			body, err := io.ReadAll(req.Body)
			if err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			sum := md5.Sum(body) // Model single-part S3 content ETags, not an integrity check.
			etag := fmt.Sprintf("%q", hex.EncodeToString(sum[:]))
			objects[key] = object{body: body, tag: etag}
			putStatuses[http.StatusOK]++
			w.Header().Set("ETag", etag)
		case http.MethodDelete:
			delete(objects, key)
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected HTTP method %s", req.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()
	client, err := s3store.NewClient(s3store.Config{
		Region: "us-east-1", Endpoint: srv.URL, PathStyle: true, HTTPClient: srv.Client(),
		Credentials: credentials.NewStaticCredentialsProvider("test-only", "test-only", ""),
	})
	if err != nil {
		t.Fatal(err)
	}
	bucket, err := OpenS3(client, "am-bucket", "pref", time.Second)
	if err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()
	const owner = "alertmanager/test/checkpoint-owner"
	if _, _, err := bucket.GetVersion(ctx, owner); !errors.Is(err, ErrNotFound) {
		t.Fatalf("read missing: %v", err)
	}
	ownerTag, err := bucket.PutIfMatch(ctx, owner, []byte("first owner"), "")
	if err != nil || ownerTag == "" {
		t.Fatalf("create returned ETag %q, err %v", ownerTag, err)
	}
	if _, err := bucket.PutIfMatch(ctx, owner, []byte("other owner"), ""); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("claim collision: %v", err)
	}
	if _, err := bucket.PutIfMatch(ctx, owner, []byte("renewed owner"), ownerTag); err != nil {
		t.Fatal(err)
	}
	body, ownerTip, err := bucket.GetVersion(ctx, owner)
	if err != nil || string(body) != "renewed owner" || ownerTip == ownerTag {
		t.Fatalf("renewal returned %q, ETag %q, err %v", body, ownerTip, err)
	}

	store := Store{Bucket: bucket}
	cp := Checkpoint{}
	tag, err := store.PutCheckpointIfMatch(ctx, "test", cp, "")
	if err != nil {
		t.Fatal(err)
	}
	cp, actual, err := store.GetCheckpointVersion(ctx, "test")
	if err != nil || tag != actual {
		t.Fatalf("read checkpoint ETag %q, want %q, err %v", actual, tag, err)
	}
	if tip, err := store.PutCheckpointIfMatch(ctx, "test", cp, tag); err != nil || tip == tag {
		t.Fatalf("rotate identical checkpoint: ETag %q, err %v", tip, err)
	}
	if _, err := store.PutCheckpointIfMatch(ctx, "test", cp, tag); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("stale checkpoint write: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if putStatuses[http.StatusOK] != 4 || putStatuses[http.StatusPreconditionFailed] != 2 {
		t.Fatalf("unexpected S3 response counts %v", putStatuses)
	}
}
