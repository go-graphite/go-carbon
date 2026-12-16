package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/s3store"
)

const testS3Shard = "sealed-fixture"
const testS3Bucket = "fixture-bucket"

type s3Fixture struct {
	shard   string
	pin     string
	objects map[string][]byte
	keys    map[string]string
}

func publishS3Fixture(t *testing.T, shard, inventory string) s3Fixture {
	t.Helper()
	f := s3Fixture{shard: shard, objects: make(map[string][]byte), keys: make(map[string]string)}
	manifest := mustRead(t, filepath.Join(inventory, manifestName))
	m := readBatchFixture(t, inventory)
	add := func(kind, name string, b []byte) {
		pin := sha256.Sum256(b)
		key := s3ObjectKey(shard, kind, pin)
		f.objects[key] = b
		if f.keys[name] == "" {
			f.keys[name] = key
		}
	}
	pin := sha256.Sum256(manifest)
	f.pin = hex.EncodeToString(pin[:])
	add("manifest", manifestName, manifest)
	for _, part := range m.Parts {
		dir := filepath.Join(inventory, part.name())
		add("descriptor", descriptorName, mustRead(t, filepath.Join(dir, descriptorName)))
		add("index", indexName, mustRead(t, filepath.Join(dir, indexName)))
		add("data", dataName, mustRead(t, filepath.Join(dir, dataName)))
	}
	return f
}

func (f s3Fixture) endpoint(t *testing.T, override func(http.ResponseWriter, *http.Request, string, []byte) bool) S3ReadConfig {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || !strings.HasPrefix(r.URL.Path, "/"+testS3Bucket+"/") {
			t.Errorf("unexpected S3 request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
			t.Error("unsigned S3 request")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		key := strings.TrimPrefix(r.URL.Path, "/"+testS3Bucket+"/")
		b, ok := f.objects[key]
		if !ok {
			http.NotFound(w, r)
			return
		}
		if override == nil || !override(w, r, key, b) {
			http.ServeContent(w, r, key, time.Time{}, bytes.NewReader(b))
		}
	}))
	t.Cleanup(srv.Close)
	return S3ReadConfig{
		Bucket: testS3Bucket, Manifests: map[string]string{f.shard: f.pin}, ConcurrentGets: 2,
		Client: s3store.Config{
			Region: "us-east-1", Endpoint: srv.URL, PathStyle: true, HTTPClient: srv.Client(),
			Credentials: credentials.NewStaticCredentialsProvider("fixture", "fixture-secret", ""),
		},
	}
}

func TestS3InventorySelectMatchesLocal(t *testing.T) {
	t.Parallel()
	inventory := runBatchFixture(t, frameSpanningSource(t), 3, DefaultPartBytes).Inventory
	fixture := publishS3Fixture(t, testS3Shard, inventory)
	cfg := fixture.endpoint(t, nil)
	local := openTestReader(t, inventory, ReaderOptions{})
	const cacheBudget = 32 << 20
	remote, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{
		PostingsCacheBytes: cacheBudget,
		BlocksCacheBytes:   cacheBudget,
		CacheShards:        maxLocalReadCacheShards,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = remote.Close() })
	if caches := remote.caches; caches.local != nil || caches.postings.budget != cacheBudget ||
		caches.blocks.budget != cacheBudget || remote.indexCache.sparsePostings != &caches.postings {
		t.Fatal("S3 must retain full-budget postings and frame caches")
	}
	if local.CacheVersion(testTenant, 0) == "" || remote.CacheVersion(testTenant, 0) == "" {
		t.Fatal("both verified snapshots should have cache versions")
	}
	if !reflect.DeepEqual(local.blocks[0].manifest, remote.blocks[0].manifest) {
		t.Fatal("mounted S3 manifest differs from the canonical local inventory")
	}
	for _, req := range []prom.SelectRequest{
		{Tenant: testTenant, Start: 11, End: 5888, Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "beta", Type: "="}}},
		{Tenant: testTenant, Start: 123, End: 456, Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "alpha|gamma", Type: "=~"}}},
		{Tenant: testTenant, Start: 0, End: 5999, LabelsOnly: true},
		{Tenant: testTenant, Start: 6000, End: 7000},
	} {
		want, err := local.Select(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		got, err := remote.Select(t.Context(), req)
		if err != nil || !equalRawTestRows(rawTestRows(got), rawTestRows(want)) {
			t.Fatalf("S3 Select differs from local for %+v: %v", req, err)
		}
	}
}

func TestS3InventoryCacheVersionTracksTenantPins(t *testing.T) {
	const otherShard, otherTenant = "other-inventory", "other-tenant"
	source := importFixture(t)
	inventory := runBatchFixture(t, source, 1, DefaultPartBytes).Inventory
	fixture := publishS3Fixture(t, testS3Shard, inventory)
	other, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: source, Root: t.TempDir(), Tenant: otherTenant, BatchSeries: 1, PartBytes: DefaultPartBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	otherFixture := publishS3Fixture(t, otherShard, other.Inventory)
	maps.Copy(fixture.objects, otherFixture.objects)

	// A different canonical manifest can pin the same parts. Vary only the
	// size cap so changes to the descriptors cannot explain a new version.
	manifest := readBatchFixture(t, inventory)
	manifest.PartBytes++
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	changed := sha256.Sum256(raw)
	fixture.objects[s3ObjectKey(testS3Shard, "manifest", changed)] = raw

	cfg := fixture.endpoint(t, nil)
	cfg.Manifests[otherShard] = otherFixture.pin
	open := func() *Reader {
		r, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.Close() })
		return r
	}
	initial := open()
	version, otherVersion := initial.CacheVersion(testTenant, 0), initial.CacheVersion(otherTenant, 0)
	if version == "" || otherVersion == "" || version == otherVersion {
		t.Fatal("expected distinct versions for both tenants")
	}
	same := open()
	if same.CacheVersion(testTenant, 0) != version || same.CacheVersion(otherTenant, 0) != otherVersion {
		t.Fatal("reopening the same pins changed a version")
	}
	cfg.Manifests[testS3Shard] = hex.EncodeToString(changed[:])
	repinned := open()
	if got := repinned.CacheVersion(testTenant, 0); got == "" || got == version {
		t.Fatal("a new pin must yield a new version")
	}
	if repinned.CacheVersion(otherTenant, 0) != otherVersion {
		t.Fatal("repinning one tenant changed another tenant's version")
	}
	if err := repinned.Close(); err != nil {
		t.Fatal(err)
	}
	if repinned.CacheVersion(testTenant, 0) != "" {
		t.Fatal("closed S3 reader returned a version")
	}
}

func TestS3InventoryRejectsInvalidObjects(t *testing.T) {
	fixture := publishS3Fixture(t, testS3Shard, runBatchFixture(t, importFixture(t), 1, DefaultPartBytes).Inventory)
	for _, name := range []string{manifestName, descriptorName, indexName, dataName} {
		for _, fault := range []string{"missing", "digest", "truncated", "wrong length"} {
			t.Run(name+"/"+fault, func(t *testing.T) {
				target := fixture.keys[name]
				want := ErrS3Corrupt
				if fault == "missing" {
					want = ErrS3Incomplete
				}
				cfg := fixture.endpoint(t, func(w http.ResponseWriter, r *http.Request, key string, b []byte) bool {
					if key != target {
						return false
					}
					switch fault {
					case "missing":
						http.NotFound(w, r)
					case "digest":
						bad := bytes.Clone(b)
						bad[len(b)-1] ^= 0x80
						_, _ = w.Write(bad)
					case "truncated":
						w.Header().Set("Content-Length", strconv.Itoa(len(b)))
						_, _ = w.Write(b[:len(b)-1])
					case "wrong length":
						_, _ = w.Write(append(bytes.Clone(b), 0))
					}
					return true
				})
				r, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{})
				if r != nil || !errors.Is(err, want) || !strings.Contains(err.Error(), target) {
					t.Fatalf("open returned reader=%v err=%v, want %v on %s", r != nil, err, want, target)
				}
			})
		}
	}
}

func TestS3SelectRejectsCorruptRange(t *testing.T) {
	fixture := publishS3Fixture(t, testS3Shard, runBatchFixture(t, importFixture(t), 1, DefaultPartBytes).Inventory)
	for _, fault := range []string{"changed bytes", "ignored range"} {
		t.Run(fault, func(t *testing.T) {
			cfg := fixture.endpoint(t, func(w http.ResponseWriter, r *http.Request, key string, b []byte) bool {
				if key != fixture.keys[dataName] || r.Header.Get("Range") == "" {
					return false
				}
				bad := bytes.Clone(b)
				if fault == "changed bytes" {
					bad[len(b)-1] ^= 1
				} else {
					r.Header.Del("Range")
				}
				http.ServeContent(w, r, key, time.Time{}, bytes.NewReader(bad))
				return true
			})
			r, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			rows, err := r.Select(t.Context(), prom.SelectRequest{Tenant: testTenant, Start: -10, End: 10})
			if rows != nil || !errors.Is(err, ErrS3Corrupt) {
				t.Fatalf("corrupt range returned %d rows, %v", len(rows), err)
			}
		})
	}
}

func TestS3CanceledOpenAndSelect(t *testing.T) {
	fixture := publishS3Fixture(t, testS3Shard, runBatchFixture(t, importFixture(t), 1, DefaultPartBytes).Inventory)
	for _, opening := range []bool{true, false} {
		started := make(chan struct{})
		ended := make(chan struct{})
		cfg := fixture.endpoint(t, func(w http.ResponseWriter, r *http.Request, key string, b []byte) bool {
			blocked := opening && key == fixture.keys[manifestName] || !opening && r.Header.Get("Range") != ""
			if !blocked {
				return false
			}
			close(started)
			defer close(ended)
			<-r.Context().Done()
			return true
		})
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		finished := make(chan struct{})
		go func() {
			defer close(finished)
			select {
			case <-started:
			case <-ctx.Done():
			}
			cancel()
		}()
		if opening {
			r, err := OpenS3Reader(ctx, cfg, ReaderOptions{})
			if r != nil || !errors.Is(err, context.Canceled) {
				cancel()
				t.Fatalf("canceled open returned reader=%v err=%v", r != nil, err)
			}
		} else {
			r, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{})
			if err != nil {
				cancel()
				t.Fatal(err)
			}
			defer r.Close()
			rows, err := r.Select(ctx, prom.SelectRequest{Tenant: testTenant, Start: -10, End: 10})
			if rows != nil || !errors.Is(err, context.Canceled) {
				cancel()
				t.Fatalf("canceled select returned %d rows, %v", len(rows), err)
			}
		}
		<-finished
		select {
		case <-ended:
		case <-time.After(time.Second):
			t.Fatal("server did not observe cancellation")
		}
	}
}
