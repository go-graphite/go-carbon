//go:build linux || darwin

package prompart

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
)

// spec: A Prometheus Select over 2 cached intake seals makes 0 range GETs.
func TestPerfS3IntakeSealCacheParityAndRepair(t *testing.T) {
	cfg := publishTestSeals(t, 2)
	var ranges atomic.Int64
	cfg = countSealGETs(cfg, nil, &ranges)
	req := prom.SelectRequest{Tenant: testTenant, Start: 1, End: 40}

	uncached := openSealCacheReader(t, cfg)
	want, err := uncached.Select(t.Context(), req)
	if err != nil || len(want) == 0 || ranges.Load() == 0 {
		t.Fatalf("uncached Select: %d series, %d range GETs, %v", len(want), ranges.Load(), err)
	}
	closeSealCacheReader(t, uncached)

	cfg.CachePath, cfg.CacheBytes, cfg.CacheIntakeSealsOnly = t.TempDir(), 1<<20, true
	r := openSealCacheReader(t, cfg)
	defer closeSealCacheReader(t, r)
	waitSealCacheReceipts(t, r)
	if got := r.s3Cache.lru.Len(); got != 2 {
		t.Fatalf("cache has %d entries, want one data object per seal", got)
	}
	checkSelect := func(query func() ([]prom.SelectSeries, error), wantGETs int64) {
		t.Helper()
		ranges.Store(0)
		got, err := query()
		if err != nil || !reflect.DeepEqual(got, want) || ranges.Load() != wantGETs {
			t.Fatalf("cached Select: %d series, %d range GETs, %v, want %d exact series and %d GETs",
				len(got), ranges.Load(), err, len(want), wantGETs)
		}
	}
	lookahead := func() ([]prom.SelectSeries, error) { return r.Select(t.Context(), req) }
	checkSelect(lookahead, 0)
	if err := os.Truncate(sealCacheDataPath(r, 0), 1); err != nil {
		t.Fatal(err)
	}
	checkSelect(lookahead, 1)
	checkSelect(lookahead, 0)

	// A one-worker mount also reads disk and repairs an invalid entry.
	r.s3QueryWorkers = 1
	path := sealCacheDataPath(r, 1)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0x80
	waitSealCacheReceipts(t, r)
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	checkSelect(lookahead, 1)
	checkSelect(lookahead, 0)
}

func TestS3IntakeSealCacheBudgetAndCancelledHydration(t *testing.T) {
	cfg := publishTestSeals(t, 2)
	cfg.CachePath, cfg.CacheBytes, cfg.CacheIntakeSealsOnly = t.TempDir(), 1<<20, true
	var full, ranges atomic.Int64
	cfg = countSealGETs(cfg, &full, &ranges)

	r := openSealCacheReader(t, cfg)
	path := sealCacheDataPath(r, 1)
	entry := r.s3Cache.entries[r.blocks[1].parts[0].s3Data.cacheKey].Value.(*s3CacheEntry)
	oneSealBytes := entry.bytes
	closeSealCacheReader(t, r)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := cfg.Client.HTTPClient
	cancelCfg := cfg
	cancelCfg.Client.HTTPClient = sealTestHTTP(func(req *http.Request) (*http.Response, error) {
		resp, err := client.Do(req)
		if err == nil && strings.Contains(req.URL.Path, "/data/") {
			resp.Body = &cancelSealBody{ReadCloser: resp.Body, cancel: cancel}
		}
		return resp, err
	})
	if failed, err := OpenS3Reader(ctx, cancelCfg, ReaderOptions{}); failed != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled hydration: reader=%p err=%v", failed, err)
	}
	pending, err := filepath.Glob(filepath.Join(cfg.CachePath, s3CacheObjects, ".pending-*"))
	if err != nil || len(pending) != 0 {
		t.Fatalf("uncommitted cache files: %v, %v", pending, err)
	}

	full.Store(0)
	r = openSealCacheReader(t, cfg)
	if got := full.Load(); got != 1 {
		t.Errorf("reopen after cancellation got %d whole data GETs, want 1", got)
	}
	closeSealCacheReader(t, r)

	cfg.CacheBytes = oneSealBytes
	r = openSealCacheReader(t, cfg)
	defer closeSealCacheReader(t, r)
	r.s3Cache.mu.Lock()
	used, entries := r.s3Cache.bytes, r.s3Cache.lru.Len()
	r.s3Cache.mu.Unlock()
	if used > cfg.CacheBytes || entries != 1 {
		t.Errorf("reduced cache budget %d bytes: got %d bytes and %d entries, want one admitted seal", cfg.CacheBytes, used, entries)
	}
}

func countSealGETs(cfg S3ReadConfig, full, ranges *atomic.Int64) S3ReadConfig {
	client := cfg.Client.HTTPClient
	cfg.Client.HTTPClient = sealTestHTTP(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodGet && strings.Contains(req.URL.Path, "/data/") {
			if req.Header.Get("Range") != "" {
				ranges.Add(1)
			} else if full != nil {
				full.Add(1)
			}
		}
		return client.Do(req)
	})
	return cfg
}

func sealCacheDataPath(r *Reader, block int) string {
	key := r.blocks[block].parts[0].s3Data.cacheKey
	return filepath.Join(r.s3Cache.root.Name(), hex.EncodeToString(key[:]))
}

// The receipt sync rejects a cached file that changed before the sync
// finished, so corrupt cached files only after their receipts are written.
func waitSealCacheReceipts(t *testing.T, r *Reader) {
	t.Helper()
	c := r.s3Cache
	deadline := time.Now().Add(5 * time.Second)
	for {
		c.mu.Lock()
		idle := c.receipts.Len() == 0 && c.pinnedBytes == 0
		c.mu.Unlock()
		if idle {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("seal cache receipts are still pending")
		}
		time.Sleep(time.Millisecond)
	}
}

func openSealCacheReader(t *testing.T, cfg S3ReadConfig) *Reader {
	t.Helper()
	r, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func closeSealCacheReader(t *testing.T, r *Reader) {
	t.Helper()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
}

type cancelSealBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b *cancelSealBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.cancel()
	return n, err
}
