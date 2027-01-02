package mimirblocks

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/testutil/s3fixture"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
)

func s3TestBlock(t *testing.T, root, metric string) string {
	t.Helper()
	id := ulid.ULID{15: 1}.String()
	dir := filepath.Join(root, id)
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	meta := fmt.Sprintf(`{"ulid":%q,"version":1,"minTime":0,"maxTime":10}`, id)
	if err := os.WriteFile(filepath.Join(dir, "meta.json"), []byte(meta), 0600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "index")
	w, err := index.NewWriter(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(w.AddSymbol("__name__"), w.AddSymbol(metric),
		w.AddSeries(0, labels.FromStrings("__name__", metric)), w.Close()); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestS3SparseHeaderRestartAndRecovery(t *testing.T) {
	root := t.TempDir()
	indexPath := s3TestBlock(t, filepath.Join(root, "examples", "archive", "team"), "sample")
	s3TestBlock(t, filepath.Join(root, "examples", "archive", "team-neighbor"), "elsewhere")
	endpoint := s3fixture.Open(t, root)
	cfg := S3Config{
		Client: endpoint.Client, Bucket: "examples", Prefix: "archive/team",
		CacheDir: t.TempDir(), HeaderCacheBytes: 64 << 10, PageCacheBytes: 4 * pageBytes,
	}
	open := func() []*Block {
		t.Helper()
		blocks, err := OpenS3Blocks(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		if len(blocks) != 1 {
			t.Fatalf("got %d blocks, want isolated prefix with one block", len(blocks))
		}
		return blocks
	}
	blocks := open()
	values, err := blocks[0].Labels(t.Context(), "__name__")
	if err := errors.Join(err, closeBlocks(blocks)); err != nil || !slices.Equal(values, []string{"sample"}) {
		t.Fatalf("label values = %v, %v", values, err)
	}
	cold := endpoint.IndexGets.Load()
	if cold == 0 || endpoint.WholeIndex.Load() != 0 || endpoint.MaxRange.Load() > scanBytes {
		t.Fatalf("startup index ranges = %d, whole = %d, max range = %d",
			cold, endpoint.WholeIndex.Load(), endpoint.MaxRange.Load())
	}
	if err := closeBlocks(open()); err != nil {
		t.Fatal(err)
	}
	if got := endpoint.IndexGets.Load(); got != cold {
		t.Fatalf("restart fetched the index again: %d → %d", cold, got)
	}
	headers, err := filepath.Glob(filepath.Join(cfg.CacheDir, "mimirblocks-v1", "*.header"))
	if err != nil || len(headers) != 1 {
		t.Fatalf("headers = %v, %v", headers, err)
	}
	for _, corrupt := range []func([]byte) []byte{
		func(b []byte) []byte { b[len(b)-1] ^= 1; return b },
		func(b []byte) []byte { return b[:len(b)/2] },
	} {
		valid, err := os.ReadFile(headers[0])
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(headers[0], corrupt(valid), 0600); err != nil {
			t.Fatal(err)
		}
		before := endpoint.IndexGets.Load()
		if err := closeBlocks(open()); err != nil {
			t.Fatal(err)
		}
		if endpoint.IndexGets.Load() == before {
			t.Fatal("damaged header was reused")
		}
	}
	validIndex, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	damaged := slices.Clone(validIndex)
	damaged[len(damaged)-1] ^= 1
	// A changed object generation forces validation of the TOC, even when
	// a header from the previous generation still exists.
	if err := os.WriteFile(indexPath, damaged, 0600); err != nil {
		t.Fatal(err)
	}
	if blocks, err := OpenS3Blocks(t.Context(), cfg); err == nil || blocks != nil {
		t.Fatalf("corrupted index TOC opened: %v, %v", blocks, err)
	}
	// The same key with changed size/ETag must not reuse a verified header.
	if err := os.Truncate(indexPath, 20); err != nil {
		t.Fatal(err)
	}
	if blocks, err := OpenS3Blocks(t.Context(), cfg); err == nil || !strings.Contains(err.Error(), "short TSDB index") || blocks != nil {
		t.Fatalf("truncated index opened: %v, %v", blocks, err)
	}
	if err := os.Remove(indexPath); err != nil {
		t.Fatal(err)
	}
	if blocks, err := OpenS3Blocks(t.Context(), cfg); !errors.Is(err, fs.ErrNotExist) || blocks != nil {
		t.Fatalf("missing index opened: %v, %v", blocks, err)
	}
}

// spec: The Mimir S3 sparse header cache accepts configured budgets up to 1 TiB.
func TestPerfS3ConfigHeaderBudgetAboveOneGiB(t *testing.T) {
	cfg := S3Config{Bucket: "examples", Prefix: "archive/team", CacheDir: t.TempDir(), HeaderCacheBytes: 1 << 40}
	cfg.Client.Region = "us-east-1"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("1 TiB header budget rejected: %v", err)
	}
	cfg.HeaderCacheBytes = 1<<40 + 1
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "header-cache-bytes") {
		t.Fatalf("header budget above 1 TiB accepted: %v", err)
	}
}

func TestS3RangeAndCacheLimits(t *testing.T) {
	root := t.TempDir()
	file := s3TestBlock(t, filepath.Join(root, "examples", "archive", "team"), "sample")
	endpoint := s3fixture.Open(t, root)
	ctx := t.Context()
	cfg := S3Config{
		Client: endpoint.Client, Bucket: "examples", Prefix: "archive/team",
		CacheDir: t.TempDir(), HeaderCacheBytes: 1,
	}
	if blocks, err := OpenS3Blocks(ctx, cfg); err == nil || !strings.Contains(err.Error(), "budget") || blocks != nil {
		t.Fatalf("insufficient cache budget accepted: %v, %v", blocks, err)
	}
	bucket, err := NewS3Bucket(ctx, cfg.Client, cfg.Bucket, cfg.Prefix)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"../team-neighbor/index", "/index", "block/../index"} {
		if _, err := bucket.Get(ctx, key, 0, 1); err == nil {
			t.Errorf("accepted key %q", key)
		}
	}

	// Exercise the streaming fallback for large postings without a large TSDB.
	key := filepath.Base(filepath.Dir(file)) + "/postings"
	const count = 300_000
	encoded := make([]byte, 4+4*count+4)
	binary.BigEndian.PutUint32(encoded, count)
	for i := 0; i < count; i++ {
		binary.BigEndian.PutUint32(encoded[4+i*4:], uint32(2*(i+1)))
	}
	binary.BigEndian.PutUint32(encoded[len(encoded)-4:], crc32.Checksum(encoded[:len(encoded)-4], crcTable))
	if err := os.WriteFile(filepath.Join(filepath.Dir(file), "postings"), encoded, 0600); err != nil {
		t.Fatal(err)
	}
	cache := newPageCache(2 * pageBytes)
	o, err := openRemoteObject(ctx, bucket, key, cache)
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(0); i < o.size; i += pageBytes {
		if _, err := o.read(ctx, i, 1); err != nil {
			t.Fatal(err)
		}
	}
	if cache.bytes <= 0 || cache.bytes > cache.limit || cache.lru.Len() >= int(o.size/pageBytes) {
		t.Fatalf("cache retains %d bytes in %d pages with limit %d", cache.bytes, cache.lru.Len(), cache.limit)
	}
	p, err := newRangedPostings(ctx, o, 0, int64(len(encoded)-4))
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []storage.SeriesRef{1, 200_001, 599_999} {
		if !p.Seek(target) || p.At() != target+1 || p.Err() != nil {
			t.Fatalf("Seek(%d) = %d, %v", target, p.At(), p.Err())
		}
	}
	if p.Next() || p.Err() != nil || endpoint.MaxRange.Load() != scanBytes {
		t.Fatalf("postings tail: err=%v max range=%d", p.Err(), endpoint.MaxRange.Load())
	}
}

// spec: A Mimir S3 chunk segment opens with 1 eight-byte range GET and no HEAD.
func TestPerfS3SegmentOpenPinsHeaderRange(t *testing.T) {
	root := t.TempDir()
	key := "block/chunks/000001"
	name := filepath.Join(root, "bucket", "tenant", key)
	if err := os.MkdirAll(filepath.Dir(name), 0700); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, chunks.SegmentHeaderSize+1)
	binary.BigEndian.PutUint32(data, chunks.MagicChunks)
	data[chunks.MagicChunksSize] = 1
	data[chunks.SegmentHeaderSize] = 42
	if err := os.WriteFile(name, data, 0600); err != nil {
		t.Fatal(err)
	}
	cfg := s3fixture.Open(t, root).Client
	client := cfg.HTTPClient
	var requests []*http.Request
	cfg.HTTPClient = testHTTPClient(func(r *http.Request) (*http.Response, error) {
		requests = append(requests, r.Clone(r.Context()))
		return client.Do(r)
	})
	ctx := t.Context()
	bucket, err := NewS3Bucket(ctx, cfg, "bucket", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	obj, err := openS3Segment(ctx, bucket, key, newPageCache(0))
	if err != nil {
		t.Fatal(err)
	}
	if obj.size != int64(len(data)) || obj.etag == "" || len(requests) != 1 ||
		requests[0].Method != http.MethodGet || requests[0].Header.Get("Range") != "bytes=0-7" {
		t.Fatalf("segment open did not pin the header GET: size %d, ETag %q, requests %v", obj.size, obj.etag, requests)
	}
	body, err := obj.get(ctx, chunks.SegmentHeaderSize, 1)
	if err != nil || !bytes.Equal(body, data[chunks.SegmentHeaderSize:]) ||
		len(requests) != 2 || requests[1].Header.Get("If-Match") != obj.etag {
		t.Fatalf("subsequent read was not pinned: body %v, error %v, requests %v", body, err, requests)
	}
}
