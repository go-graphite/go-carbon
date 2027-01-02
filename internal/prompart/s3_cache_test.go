//go:build linux || darwin

package prompart

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
)

// spec: A verified Prometheus S3 inventory retained across a restart requires 0 GETs for the fixture Select.
func TestPerfS3CacheVerifiedRestartAndRepair(t *testing.T) {
	t.Parallel()

	// Every receipt and corrupt-object path works with a single frame.
	source := writeSourceBlock(t, blockBounds{0, 6000}, []testSeries{{
		labels: []prom.Label{{Name: prom.NameLabel, Value: "metric"}},
		times:  [][]int64{{11, 1000, 5888}},
	}}, nil)
	inventory := runBatchFixture(t, source, 1, DefaultPartBytes).Inventory
	f := publishS3Fixture(t, testS3Shard, inventory)
	var gets atomic.Int64
	cfg := f.endpoint(t, func(http.ResponseWriter, *http.Request, string, []byte) bool {
		gets.Add(1)
		return false
	})
	cfg.CachePath, cfg.CacheBytes = t.TempDir(), 8<<20
	req := prom.SelectRequest{Tenant: testTenant, Start: 11, End: 5888}
	local := openTestReader(t, inventory, ReaderOptions{})
	want, err := local.Select(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	wantRows := rawTestRows(want)
	var inventoryBytes uint64
	for _, data := range f.objects {
		inventoryBytes += uint64(len(data))
	}
	openAndCompare := func(wantGets int64, wantHashed uint64) *s3ReadSource {
		t.Helper()
		gets.Store(0)
		r, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{})
		if err != nil {
			t.Fatal(err)
		}
		source := r.blocks[0].parts[0].s3Data.source
		got, selectErr := r.Select(t.Context(), req)
		closeErr := r.Close()
		if selectErr != nil || closeErr != nil || !equalRawTestRows(rawTestRows(got), wantRows) {
			t.Fatalf("cached Select differs from the canonical inventory: select=%v close=%v", selectErr, closeErr)
		}
		if gets.Load() != wantGets || r.S3StartupBytesHashed() != wantHashed {
			t.Fatalf("got %d GETs and %d hashed bytes, want %d and %d", gets.Load(), r.S3StartupBytesHashed(), wantGets, wantHashed)
		}
		return source
	}
	cached := openAndCompare(int64(len(f.objects)), inventoryBytes)
	openAndCompare(0, 0)
	publication := sha256.Sum256(f.objects[f.keys[manifestName]])
	diskPath := func(name string) string {
		key := f.keys[name]
		digest := sha256.Sum256(f.objects[key])
		cacheKey := s3CacheDigest(cached, publication, key, digest, 0, 0)
		return filepath.Join(cfg.CachePath, s3CacheObjects, hex.EncodeToString(cacheKey[:]))
	}
	dataPath := diskPath(dataName)
	indexReceipt := diskPath(indexName) + s3ReceiptSuffix
	dataReceipt := dataPath + s3ReceiptSuffix
	for _, tc := range []struct {
		name, path string
		damage     func([]byte) []byte
	}{
		{"truncated receipt", dataReceipt, func(b []byte) []byte { return b[:len(b)-1] }},
		{"corrupt frame table", dataReceipt, func(b []byte) []byte {
			b[s3ReceiptHeader-sha256.Size] ^= 0x80
			return b
		}},
		{"foreign receipt", dataReceipt, func([]byte) []byte { return mustRead(t, indexReceipt) }},
		{"truncated data", dataPath, func(b []byte) []byte { return b[:len(b)-1] }},
		{"in-place data corruption with preserved mtime", dataPath, func(b []byte) []byte {
			b[len(b)-1] ^= 0x80
			return b
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info, err := os.Stat(tc.path)
			if err != nil {
				t.Fatal(err)
			}
			// Give the identity check a known different ctime even on a
			// filesystem with coarse application-visible mtime precision.
			past := time.Unix(1, 0)
			if err := os.Chtimes(tc.path, past, past); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(tc.path, tc.damage(mustRead(t, tc.path)), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(tc.path, info.ModTime(), info.ModTime()); err != nil {
				t.Fatal(err)
			}
			openAndCompare(1, uint64(len(f.objects[f.keys[dataName]])))
			openAndCompare(0, 0)
		})
	}
}

func TestS3CacheConcurrentEvictionMatchesLocal(t *testing.T) {
	t.Parallel()

	inventory := frameSpanningInventory(t, 1)
	f := publishS3Fixture(t, testS3Shard, inventory)
	var rangeGets atomic.Int64
	cfg := f.endpoint(t, func(_ http.ResponseWriter, r *http.Request, _ string, _ []byte) bool {
		if r.Header.Get("Range") != "" {
			rangeGets.Add(1)
		}
		return false
	})
	cfg.CachePath = t.TempDir()
	dataBytes := int64(len(f.objects[f.keys[dataName]]))
	cfg.CacheBytes = dataBytes + (4 << 10)
	var total int64
	for _, data := range f.objects {
		total += int64(len(data))
	}
	if cfg.CacheBytes >= total {
		t.Fatal("fixture must exceed the disk budget")
	}
	r, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	local := openTestReader(t, inventory, ReaderOptions{})
	names := []string{"alpha", "beta", "gamma"}
	requests := make([]prom.SelectRequest, len(names))
	want := make([][]RawSeries, len(names))
	for i, name := range names {
		req := prom.SelectRequest{Tenant: testTenant, Start: 11, End: 5888, Matchers: []prom.Matcher{
			{Name: prom.NameLabel, Value: name, Type: "="},
		}}
		rows, err := local.Select(t.Context(), req)
		if err != nil || len(rows) == 0 {
			t.Fatalf("bad local reference for %q: %v", name, err)
		}
		requests[i], want[i] = req, rawTestRows(rows)
	}
	var group sync.WaitGroup
	for i := range 6 {
		group.Go(func() {
			for j := range 6 {
				at := (i + j) % len(requests)
				got, err := r.Select(t.Context(), requests[at])
				if err != nil || !equalRawTestRows(rawTestRows(got), want[at]) {
					t.Errorf("evicted Select differs for %q: %v", names[at], err)
					return
				}
				r.s3Cache.mu.Lock()
				used := r.s3Cache.bytes
				r.s3Cache.mu.Unlock()
				if used > cfg.CacheBytes {
					t.Errorf("cache charged %d bytes, over budget %d", used, cfg.CacheBytes)
				}
			}
		})
	}
	group.Wait()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if rangeGets.Load() == 0 {
		t.Fatal("Select never fell back to S3 after whole-object eviction")
	}
	entries, err := os.ReadDir(filepath.Join(cfg.CachePath, s3CacheObjects))
	if err != nil {
		t.Fatal(err)
	}
	var diskBytes int64
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			t.Fatal(err)
		}
		diskBytes += info.Size()
	}
	if diskBytes == 0 || diskBytes > cfg.CacheBytes {
		t.Fatalf("cache persisted %d bytes, budget %d", diskBytes, cfg.CacheBytes)
	}
}

func TestS3CachePinsInFlightFiles(t *testing.T) {
	data := bytes.Repeat([]byte{0x17}, 64)
	ctx := t.Context()
	c, err := openS3Cache(t.TempDir(), int64(s3ReceiptHeader+len(data)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := c.close(false); err != nil {
			t.Error(err)
		}
	}()
	first, second := sha256.Sum256(data), sha256.Sum256([]byte("second"))
	if err := c.saveRange(ctx, first, data); err != nil {
		t.Fatal(err)
	}
	f, err := c.open(first)
	if err != nil || f == nil {
		t.Fatalf("pin first entry: %v", err)
	}
	// A second reservation cannot evict the charged, open descriptor.
	write, err := c.startWrite(second, int64(len(data)), 0)
	if write != nil || err != nil {
		t.Fatalf("staging admitted while the only entry is pinned: %v", err)
	}
	got := make([]byte, len(data))
	_, readErr := f.file.ReadAt(got, 0)
	ok, err := f.release(readErr == nil)
	if !ok || err != nil || !bytes.Equal(got, data) {
		t.Fatalf("pinned bytes changed: read=%v release=%v", readErr, err)
	}
}

func TestS3CachePathAndExclusiveOwner(t *testing.T) {
	f := publishS3Fixture(t, testS3Shard, runBatchFixture(t, importFixture(t), 1, DefaultPartBytes).Inventory)
	cfg := f.endpoint(t, nil)
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, []byte("occupied"), 0600); err != nil {
		t.Fatal(err)
	}
	for i, test := range []struct {
		path string
		size int64
		want string
	}{
		{dir, 0, "positive cache-bytes"},
		{"", 1, "absolute cache-path"},
		{"relative", 1, "absolute cache-path"},
		{dir, -1, "positive cache-bytes"},
		{file, 1, "open Prometheus S3 cache"},
	} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			cfg.CachePath, cfg.CacheBytes = test.path, test.size
			if r, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{}); r != nil || err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("open error %v, want %q", err, test.want)
			}
		})
	}
	cfg.CachePath, cfg.CacheBytes = dir, 1<<20
	r, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if second, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{}); second != nil || err == nil || !strings.Contains(err.Error(), "open Prometheus S3 cache") {
		t.Fatalf("second reader acquired cache directory: %v", err)
	}
}

func TestS3FrameTableCacheRestartAndRepair(t *testing.T) {
	t.Parallel()
	inventory := frameSpanningInventory(t, 1)
	f := exportS3Fixture(t, inventory)
	var gets atomic.Int64
	cfg := f.endpoint(t, func(http.ResponseWriter, *http.Request, string, []byte) bool {
		gets.Add(1)
		return false
	})
	cfg.CachePath, cfg.CacheBytes, cfg.QueryReadWorkers = t.TempDir(), 8<<20, 2
	local := openTestReader(t, inventory, ReaderOptions{})
	req := prom.SelectRequest{Tenant: testTenant, Start: 11, End: 5888,
		Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "beta", Type: "="}}}
	reopen := func() (*Reader, int64) {
		t.Helper()
		gets.Store(0)
		r, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.Close() })
		return r, gets.Load()
	}
	first, count := reopen()
	if count != int64(1+2*len(first.blocks[0].parts)) {
		t.Fatalf("initial open read %d objects", count)
	}
	checkSparseParity(t, first, local, req)
	if gets.Load() <= count {
		t.Fatal("first select never fetched a range")
	}
	source := first.blocks[0].parts[0].s3Data.source
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second, count := reopen()
	checkSparseParity(t, second, local, req)
	if count != 0 || gets.Load() != 0 || second.S3StartupBytesHashed() != 0 {
		t.Fatalf("restart missed verified metadata or ranges, got %d open GETs and %d total GETs", count, gets.Load())
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}

	key := f.keys[s3FrameTableName]
	digest := sha256.Sum256(f.objects[key])
	cacheKey := s3CacheDigest(source, sha256.Sum256(f.objects[f.keys[manifestName]]), key, digest, 0, 0)
	diskPath := filepath.Join(cfg.CachePath, s3CacheObjects, hex.EncodeToString(cacheKey[:]))
	if err := os.Truncate(diskPath, 1); err != nil {
		t.Fatal(err)
	}
	repaired, count := reopen()
	checkSparseParity(t, repaired, local, req)
	if count != 1 || gets.Load() != 1 || repaired.S3StartupBytesHashed() != uint64(len(f.objects[key])) {
		t.Fatalf("restart failed to repair only the damaged table, got %d open GETs and %d total GETs", count, gets.Load())
	}
}
