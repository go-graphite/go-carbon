package prompart

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/s3store"
)

// spec: The Prometheus compact retirement verifier checks 28 dense journal keys with 2 S3 LIST calls and no HEAD calls.
func TestPerfCompactRetirementListExactIdentities(t *testing.T) {
	store := &publicationS3{}
	cfg := store.endpoint(t)
	endpoint, err := url.Parse(cfg.Client.Endpoint)
	if err != nil {
		t.Fatal(err)
	}
	type requests struct{ list, head, get int }
	var counted requests
	var malformed bool
	httpClient := cfg.Client.HTTPClient
	cfg.Client.Endpoint = ""
	cfg.Client.HTTPClient = compactRetirementClient(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "s3.us-east-1.amazonaws.com" {
			return nil, fmt.Errorf("unexpected fixture endpoint %q", r.URL.Host)
		}
		switch {
		case r.URL.Query().Get("list-type") == "2":
			counted.list++
			if malformed {
				w := httptest.NewRecorder()
				fmt.Fprint(w, "<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>1</KeyCount></ListBucketResult>")
				return w.Result(), nil
			}
		case r.Method == http.MethodHead:
			counted.head++
		case r.Method == http.MethodGet:
			counted.get++
		}
		call := r.Clone(r.Context())
		call.URL.Scheme, call.URL.Host = endpoint.Scheme, endpoint.Host
		return httpClient.Do(call)
	})
	client, err := s3store.NewClient(cfg.Client)
	if err != nil {
		t.Fatal(err)
	}

	const journal = "prom-journal-v1/stream/request-"
	const checkpoint = "prom-intake-checkpoint-v2/checkpoints/owner/"
	observe := retentionKeyObserver{client, cfg.Bucket, time.Second, []string{journal, checkpoint}}
	store.mu.Lock()
	store.opaqueETags = make(map[string]string)
	add := func(key string) intakeDeleteKey {
		raw := []byte{1, 2, 3}
		tag := `"opaque-fixture-etag"`
		store.objects[key], store.opaqueETags[key] = raw, tag
		return intakeDeleteKey{Key: key, ETag: tag, Bytes: uint64(len(raw))}
	}
	for i := 1; i <= 30; i++ {
		add(fmt.Sprintf("%s%020d", journal, i))
	}
	var dense []intakeDeleteKey
	for i := 2; i < 30; i++ {
		dense = append(dense, add(fmt.Sprintf("%s%020d", journal, i)))
	}
	link := add(checkpoint + "other")
	store.listPageSize = 15
	store.mu.Unlock()

	check := func(t *testing.T, keys []intakeDeleteKey, attempted, changed bool, want requests) {
		t.Helper()
		counted = requests{}
		err := verifyRetentionPage(t.Context(), observe, keys, attempted)
		if changed && !errors.Is(err, errCompactProofIdentity) || !changed && err != nil {
			t.Fatalf("verification returned %v, want identity failure=%t", err, changed)
		}
		if counted != want {
			t.Fatalf("requests %+v, want %+v", counted, want)
		}
	}
	t.Run("dense ordered interval over two pages", func(t *testing.T) {
		reversed := slices.Clone(dense)
		slices.Reverse(reversed)
		check(t, reversed, false, false, requests{list: 2})
		store.mu.Lock()
		defer store.mu.Unlock()
		if got := slices.Clone(store.lists); len(got) != 2 || got[0].prefix != journal ||
			got[0].after != strings.TrimSuffix(dense[0].Key, "2") || got[1] != got[0] {
			t.Fatalf("unexpected LIST bounds: %+v", got)
		}
	})
	t.Run("single key", func(t *testing.T) {
		check(t, dense[:1], false, false, requests{head: 1})
	})
	t.Run("sparse independent scopes", func(t *testing.T) {
		check(t, []intakeDeleteKey{dense[0], link}, false, false, requests{head: 2})
	})
	t.Run("sparse one scope", func(t *testing.T) {
		check(t, []intakeDeleteKey{dense[0], dense[len(dense)-1]}, false, false, requests{head: 2})
	})
	t.Run("truncated before interval end", func(t *testing.T) {
		store.mu.Lock()
		store.listPageSize = 3
		store.mu.Unlock()
		t.Cleanup(func() {
			store.mu.Lock()
			store.listPageSize = 15
			store.mu.Unlock()
		})
		check(t, dense[:13], false, false, requests{list: 1, head: 13})
	})
	t.Run("malformed page grants no absence", func(t *testing.T) {
		malformed = true
		t.Cleanup(func() { malformed = false })
		check(t, dense[:13], false, false, requests{list: 1, head: 13})
	})
	t.Run("same raw tag at another size is changed", func(t *testing.T) {
		refs := slices.Clone(dense[:13])
		refs[0].Bytes++
		check(t, refs, true, true, requests{list: 1})
	})
	t.Run("an absent object requires an intent", func(t *testing.T) {
		store.mu.Lock()
		delete(store.objects, dense[1].Key)
		store.mu.Unlock()
		check(t, dense[:13], false, true, requests{list: 1})
		check(t, dense[:13], true, false, requests{list: 1})
	})
}
