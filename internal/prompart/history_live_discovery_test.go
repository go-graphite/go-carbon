package prompart

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/testutil/s3fixture"
	"github.com/go-graphite/go-carbon/mimirblocks"
)

type historyObjectClient func(*http.Request) (*http.Response, error)

func (f historyObjectClient) Do(req *http.Request) (*http.Response, error) { return f(req) }

func TestHistoryLiveDiscovery(t *testing.T) {
	t.Parallel()
	objects := t.TempDir()
	dir := filepath.Join(objects, "test", "tenant")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	first := createHistoryBlock(t, dir, 1, "first", 10)
	noMeta := createHistoryBlock(t, dir, 2, "second", 20)
	noIndex := createHistoryBlock(t, dir, 3, "third", 30)
	noRange := createHistoryBlock(t, dir, 4, "fourth", 40)
	noChunk := createHistoryBlock(t, dir, 5, "fifth", 50)
	expired := createHistoryBlock(t, dir, 6, "expired", 60)
	last := createHistoryBlock(t, dir, 7, "last", 70)
	now := time.Now()
	// The published order deliberately differs from the canonical order.
	publishHistoryIndex(t, dir, 2, now, []historyIndexBlock{last, noChunk, noMeta, expired, noRange, noIndex, first},
		historyIndexMark{ID: expired.ID, Time: now.Add(-time.Hour).Unix()})

	endpoint := s3fixture.Open(t, objects)
	client := endpoint.Client.HTTPClient
	missing := map[string]string{
		noMeta.ID + "/meta.json":      http.MethodGet,
		noIndex.ID + "/index":         http.MethodHead,
		noRange.ID + "/index":         http.MethodGet,
		noChunk.ID + "/chunks/000001": http.MethodGet,
	}
	var recovered atomic.Bool
	endpoint.Client.HTTPClient = historyObjectClient(func(req *http.Request) (*http.Response, error) {
		key := strings.TrimPrefix(req.URL.Path, "/test/tenant/")
		if !recovered.Load() && missing[key] == req.Method {
			return &http.Response{StatusCode: http.StatusNotFound, Header: make(http.Header),
				Body: io.NopCloser(strings.NewReader("<Error><Code>NoSuchKey</Code></Error>"))}, nil
		}
		if strings.HasPrefix(key, expired.ID+"/") {
			t.Errorf("tried to open expired block: %s", key)
		}
		return client.Do(req)
	})
	req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 100}
	var baseline []byte
	for _, concurrency := range []int{1, 4} {
		s3 := mimirblocks.S3Config{
			Client: endpoint.Client, Bucket: "test", Prefix: "tenant", CacheDir: t.TempDir(),
			HeaderCacheBytes: 1 << 20, PageCacheBytes: 1 << 20, DiskPageCacheBytes: 1 << 20,
			IndexSectionsCacheBytes: 1 << 20,
		}
		reader, err := OpenHistorySources(t.Context(), map[string]HistorySource{
			testTenant: {S3Bucket: &s3, IndexLookupCacheBytes: 1 << 20, Sync: mimirblocks.SyncConfig{
				SyncInterval: time.Hour, DeletionDelay: time.Minute, MetaFetchConcurrency: concurrency,
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := reader.Close(); err != nil {
				t.Error(err)
			}
		})
		live := reader.tenants[testTenant].live
		requireHistoryMetrics(t, reader, req, "first", "last")
		if cost := live.source.DiscoveryCounts(); cost.MetaGets != 6 || cost.MissingBlocks != 4 {
			t.Fatalf("concurrency %d: discovery counts %+v", concurrency, cost)
		}
		var inventory []string
		for _, block := range live.current.snapshot.Blocks {
			names, err := block.Labels(t.Context(), prom.NameLabel)
			if err != nil {
				t.Fatal(err)
			}
			inventory = append(inventory, names...)
		}
		if !slices.Equal(inventory, []string{"first", "last"}) {
			t.Fatalf("concurrency %d: inventory order %v", concurrency, inventory)
		}
		rows, err := reader.SelectWithLimits(t.Context(), req, prom.QueryLimits{})
		if err != nil {
			t.Fatal(err)
		}
		answer, err := json.Marshal(rows)
		if err != nil {
			t.Fatal(err)
		}
		if concurrency == 1 {
			baseline = answer
			continue
		}
		if !bytes.Equal(answer, baseline) {
			t.Fatalf("metadata concurrency changed answer: %s vs %s", answer, baseline)
		}
		// Still listed in the same index. The earlier omission must not
		// put these blocks into the retained/immutable set.
		recovered.Store(true)
		live.refresh(t.Context(), now)
		requireHistoryMetrics(t, reader, req, "fifth", "first", "fourth", "last", "second", "third")
		if cost := live.source.DiscoveryCounts(); cost.MetaGets != 10 || cost.MissingBlocks != 4 {
			t.Fatalf("discovery counts after recovery: %+v", cost)
		}
	}
}

func TestHistoryReadyWaitsForEveryFirstGeneration(t *testing.T) {
	pending := &historySync{}
	r := &HistoryReader{tenants: map[string]historyMount{"pending": {live: pending}}}
	if err := r.Ready(); !errors.Is(err, errHistoryStarting) {
		t.Fatalf("pending history readiness: %v", err)
	}

	good, bad := t.TempDir(), t.TempDir()
	setup := func(dir string) HistorySource {
		return HistorySource{FileBucket: dir, Sync: mimirblocks.SyncConfig{SyncInterval: time.Hour}}
	}
	if err := os.WriteFile(filepath.Join(bad, "bucket-index.json.gz"), []byte("not gzip"), 0600); err != nil {
		t.Fatal(err)
	}
	r, err := OpenHistorySources(t.Context(), map[string]HistorySource{"good": setup(good), "bad": setup(bad)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	var corrupt *mimirblocks.CorruptBucketIndexError
	if err := r.Ready(); !errors.As(err, &corrupt) || !strings.Contains(err.Error(), `tenant "bad"`) {
		t.Fatalf("failed history readiness: %v", err)
	}
	now := time.Now()
	publishHistoryIndex(t, bad, 2, now, nil)
	r.tenants["bad"].live.refresh(t.Context(), now)
	if err := r.Ready(); err != nil {
		t.Fatalf("ready after both generations published: %v", err)
	}
}
