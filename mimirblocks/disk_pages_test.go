package mimirblocks

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/testutil/s3fixture"
	"github.com/prometheus/prometheus/storage"
)

func pageTestObject(t *testing.T, data []byte) (*s3fixture.Endpoint, string) {
	t.Helper()
	root := t.TempDir()
	path := filepath.Join(root, "examples", "archive", "index")
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	return s3fixture.Open(t, root), path
}

func TestDiskPageRestoreOrderAndAccounting(t *testing.T) {
	root := t.TempDir()
	cost := diskPageCost(1 + diskPageChecksum)
	largeCost := diskPageCost(4096 + diskPageChecksum)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	open := func(budget int64) *diskPages {
		t.Helper()
		cache, err := openDiskPages(root, budget, 1)
		check(err)
		return cache
	}
	checkState := func(cache *diskPages, wantBytes int64, want ...[sha256.Size]byte) {
		t.Helper()
		var got [][sha256.Size]byte
		for e := cache.lru.Back(); e != nil; e = e.Prev() {
			got = append(got, e.Value.(diskPage).id)
		}
		if !slices.Equal(got, want) || len(cache.entries) != len(want) || cache.bytes != wantBytes {
			t.Fatalf("restore got order %x, %d entries, %d bytes; want %x, %d entries, %d bytes",
				got, len(cache.entries), cache.bytes, want, len(want), wantBytes)
		}
	}

	old, firstTie, secondTie := [sha256.Size]byte{0x10}, [sha256.Size]byte{0x20}, [sha256.Size]byte{0x30}
	missing, partial, extra := [sha256.Size]byte{0x40}, [sha256.Size]byte{0x50}, [sha256.Size]byte{0x60}
	invalidSize, symlink, uppercase := [sha256.Size]byte{0x70}, [sha256.Size]byte{0x80}, [sha256.Size]byte{0xAB}
	cache := open(8 * cost)
	cache.write(secondTie, make([]byte, 4096))
	cache.write(firstTie, []byte{2})
	cache.write(missing, []byte{4})
	cache.write(old, []byte{1})
	check(cache.release())

	check(os.Remove(cache.name(missing)))
	check(writeDiskPage(cache.name(extra), extra, []byte{6}))
	// A crash can leave a named file with a checksum and only part of its body.
	check(os.WriteFile(cache.name(partial), []byte{0, 0, 0, 0, 5}, 0600))
	check(os.WriteFile(cache.name(invalidSize), make([]byte, diskPageChecksum), 0600))
	check(os.Symlink(cache.name(extra), cache.name(symlink)))
	upperPath := filepath.Join(cache.dir, strings.ToUpper(filepath.Base(cache.name(uppercase))))
	check(os.WriteFile(upperPath, []byte("ignored"), 0600))
	tmpPath := filepath.Join(cache.dir, ".header-tmp-crash")
	check(os.WriteFile(tmpPath, nil, 0600))
	// Unrelated files, including a torn or stale sidecar from another build,
	// never provide restore metadata.
	check(os.WriteFile(filepath.Join(cache.dir, ".page-index.tmp"), []byte("torn"), 0600))
	check(os.WriteFile(filepath.Join(cache.dir, ".page-index"), []byte("outdated"), 0600))

	start := time.Unix(1_600_000_000, 0)
	for id, offset := range map[[sha256.Size]byte]time.Duration{
		old: 0, firstTie: time.Second, secondTie: time.Second, partial: 2 * time.Second, extra: 3 * time.Second,
	} {
		at := start.Add(offset)
		check(os.Chtimes(cache.name(id), at, at))
	}

	cache = open(8 * cost)
	checkState(cache, 4*cost+largeCost, old, firstTie, secondTie, partial, extra)
	for _, path := range []string{cache.name(invalidSize), cache.name(symlink), tmpPath} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("invalid cache entry remains at %s: %v", path, err)
		}
	}
	if data := cache.read(partial, 1); data != nil {
		t.Fatalf("crashed write returned %x", data)
	}
	checkState(cache, 3*cost+largeCost, old, firstTie, secondTie, extra)
	check(cache.release())

	cache = open(largeCost + cost)
	checkState(cache, largeCost+cost, secondTie, extra)
	if data := cache.read(extra, 1); !bytes.Equal(data, []byte{6}) {
		t.Fatalf("restored payload %x, want 06", data)
	}
	check(cache.release())
	cache = open(8 * cost)
	checkState(cache, largeCost+cost, secondTie, extra)
	check(cache.release())
}

// spec: Reopening the Mimir disk page cache serves a retained index page with 0 S3 index GETs.
func TestPerfDiskPageCache(t *testing.T) {
	payload := make([]byte, 3*pageBytes+7)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	endpoint, objectPath := pageTestObject(t, payload)
	ctx := t.Context()
	bucket, err := NewS3Bucket(ctx, endpoint.Client, "examples", "archive")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	budget := 2 * diskPageCost(pageBytes+diskPageChecksum)
	open := func(budget int64) *remoteObject {
		t.Helper()
		pages := newPageCache(0)
		disk, err := openDiskPages(dir, budget, 1)
		if err != nil {
			t.Fatal(err)
		}
		pages.disk = disk
		t.Cleanup(func() {
			if disk.lock != nil {
				if err := disk.release(); err != nil {
					t.Error(err)
				}
			}
		})
		o, err := openRemoteObject(ctx, bucket, "index", pages)
		if err != nil {
			t.Fatal(err)
		}
		return o
	}
	closeDisk := func(o *remoteObject) {
		t.Helper()
		if err := o.pages.disk.release(); err != nil {
			t.Fatal(err)
		}
		o.pages.disk.lock = nil
	}
	check := func(o *remoteObject, offset, length, gets int64) {
		t.Helper()
		got, err := o.read(ctx, offset, length)
		if err != nil || !bytes.Equal(got, payload[offset:offset+length]) {
			t.Fatalf("read %d+%d: %v, equal=%t", offset, length, err, bytes.Equal(got, payload[offset:offset+length]))
		}
		if n := endpoint.IndexGets.Load(); n != gets {
			t.Fatalf("read %d+%d: %d GETs, want %d", offset, length, n, gets)
		}
		if disk := o.pages.disk; disk.bytes > disk.limit {
			t.Fatalf("charged %d bytes under a budget of %d", disk.bytes, disk.limit)
		}
	}
	o := open(budget)
	check(o, pageBytes-5, 10, 1) // One cold request fills two adjacent pages.
	check(o, pageBytes-5, 10, 1)
	check(o, 0, 1, 1) // Mark page zero as most recently used.
	check(o, 2*pageBytes, 1, 2)
	if o.pages.disk.contains(o.diskID(pageBytes)) {
		t.Fatal("least recently used page was not evicted")
	}
	closeDisk(o)
	o = open(budget)
	check(o, 0, 1, 2)
	check(o, 2*pageBytes, 1, 2)
	cached := o.pages.disk.name(o.diskID(2 * pageBytes))
	corrupt, err := os.ReadFile(cached)
	if err != nil {
		t.Fatal(err)
	}
	corrupt[len(corrupt)-1] ^= 0x80
	if err := os.WriteFile(cached, corrupt, 0600); err != nil {
		t.Fatal(err)
	}
	check(o, 2*pageBytes, 1, 3)
	if err := os.Truncate(cached, 7); err != nil {
		t.Fatal(err)
	}
	closeDisk(o)
	o = open(budget)
	check(o, 2*pageBytes, 1, 4)
	check(o, 3*pageBytes+4, 3, 5) // The short final page has an exact length.
	check(o, 3*pageBytes+4, 3, 5)
	closeDisk(o)

	// A smaller budget evicts saved pages immediately, and a new object
	// generation cannot hit any cached bytes for the old generation.
	old := o.id
	payload = append(payload, 33)
	if err := os.WriteFile(objectPath, payload, 0600); err != nil {
		t.Fatal(err)
	}
	o = open(diskPageCost(7 + diskPageChecksum))
	if o.id == old || o.pages.disk.lru.Len() != 1 {
		t.Fatalf("changed generation: same=%t, retained pages=%d", o.id == old, o.pages.disk.lru.Len())
	}
	check(o, 3*pageBytes+4, 4, 6)
	check(o, 0, 1, 7)
	check(o, 0, 1, 8) // A page larger than the budget is served through.
}

func TestDiskPageBatchFitsBudget(t *testing.T) {
	payload := make([]byte, 3*pageBytes)
	endpoint, _ := pageTestObject(t, payload)
	bucket, err := NewS3Bucket(t.Context(), endpoint.Client, "examples", "archive")
	if err != nil {
		t.Fatal(err)
	}
	disk, err := openDiskPages(t.TempDir(), diskPageCost(pageBytes+diskPageChecksum), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := disk.release(); err != nil {
			t.Error(err)
		}
	}()
	pages := newPageCache(0)
	pages.disk = disk
	o, err := openRemoteObject(t.Context(), bucket, "index", pages)
	if err != nil {
		t.Fatal(err)
	}
	data, err := o.read(t.Context(), 0, int64(len(payload)))
	if err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("read: %v, equal=%t", err, bytes.Equal(data, payload))
	}
	if gets, largest := endpoint.IndexGets.Load(), endpoint.MaxRange.Load(); gets != 3 || largest != pageBytes {
		t.Fatalf("received %d GETs with largest %d bytes, want three individual pages", gets, largest)
	}
}

// spec: Concurrent Mimir disk-page writers fill a 2-page cache without retaining extra pages or reservations.
func TestPerfDiskPageConcurrentWritesFitBudget(t *testing.T) {
	size := int64(pageBytes)
	cost := diskPageCost(size + diskPageChecksum)
	disk, err := openDiskPages(t.TempDir(), 2*cost, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := disk.release(); err != nil {
			t.Error(err)
		}
	})
	const writers = 8
	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() {
			disk.write([32]byte{byte(i)}, bytes.Repeat([]byte{byte(i)}, int(size)))
		})
	}
	wg.Wait()

	if disk.bytes != 2*cost || disk.reserved != 0 || len(disk.writing) != 0 || len(disk.entries) != 2 {
		t.Fatalf("cache entries=%d charged=%d reserved=%d writes=%d",
			len(disk.entries), disk.bytes, disk.reserved, len(disk.writing))
	}
	for id := range disk.entries {
		data := disk.read(id, size)
		if !bytes.Equal(data, bytes.Repeat([]byte{id[0]}, int(size))) {
			t.Fatalf("page %x did not round-trip", id)
		}
	}
}

type pageHTTPClient func(*http.Request) (*http.Response, error)

func (f pageHTTPClient) Do(r *http.Request) (*http.Response, error) { return f(r) }

type waitForPageContext struct {
	context.Context
	joined chan struct{}
	once   sync.Once
}

func (c *waitForPageContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.joined) })
	return c.Context.Done()
}

func TestSamePageFetchCoalesces(t *testing.T) {
	endpoint, _ := pageTestObject(t, []byte("page contents"))
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	entered, respond := make(chan struct{}), make(chan struct{})
	var once sync.Once
	underlying := endpoint.Client.HTTPClient
	endpoint.Client.HTTPClient = pageHTTPClient(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodGet {
			once.Do(func() { close(entered) })
			select {
			case <-respond:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		}
		return underlying.Do(r)
	})
	bucket, err := NewS3Bucket(ctx, endpoint.Client, "examples", "archive")
	if err != nil {
		t.Fatal(err)
	}
	o, err := openRemoteObject(ctx, bucket, "index", newPageCache(0))
	if err != nil {
		t.Fatal(err)
	}
	const callers = 8
	type result struct {
		data []byte
		err  error
	}
	results := make(chan result, callers)
	read := func(ctx context.Context) {
		data, err := o.read(ctx, 0, 4)
		results <- result{data, err}
	}
	go read(ctx)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("no range request")
	}
	for i := 1; i < callers; i++ {
		waiter := &waitForPageContext{Context: ctx, joined: make(chan struct{})}
		go read(waiter)
		select {
		case <-waiter.joined:
		case <-ctx.Done():
			t.Fatal("caller did not join the pending read")
		}
	}
	close(respond)
	for range callers {
		if got := <-results; got.err != nil || !bytes.Equal(got.data, []byte("page")) {
			t.Fatalf("read = %q, %v", got.data, got.err)
		}
	}
	if n := endpoint.IndexGets.Load(); n != 1 {
		t.Fatalf("concurrent readers issued %d GETs, want 1", n)
	}
}

func TestDiskRangedPostingsSeek(t *testing.T) {
	const count = 300_000
	// The first posting straddles the page edge, and every later page has
	// the same alignment. Exercise both sequential Next and binary Seek.
	start := pageBytes - 5
	data := make([]byte, start+4+4*count+4)
	record := data[start:]
	binary.BigEndian.PutUint32(record, count)
	for i := range count {
		binary.BigEndian.PutUint32(record[4+4*i:], uint32(2*(i+1)))
	}
	binary.BigEndian.PutUint32(record[len(record)-4:], crc32.Checksum(record[:len(record)-4], crcTable))
	endpoint, _ := pageTestObject(t, data)
	bucket, err := NewS3Bucket(t.Context(), endpoint.Client, "examples", "archive")
	if err != nil {
		t.Fatal(err)
	}
	disk, err := openDiskPages(t.TempDir(), 2<<20, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := disk.release(); err != nil {
			t.Error(err)
		}
	}()
	pages := newPageCache(pageBytes * 2)
	pages.disk = disk
	o, err := openRemoteObject(t.Context(), bucket, "index", pages)
	if err != nil {
		t.Fatal(err)
	}
	for pass := range 2 {
		p, err := newRangedPostings(t.Context(), o, start, int64(len(record)-4))
		if err != nil {
			t.Fatal(err)
		}
		before := endpoint.IndexGets.Load()
		for _, target := range []storage.SeriesRef{1, 31_999, 300_000, 599_999} {
			want := (target + 1) &^ 1
			if !p.Seek(target) || p.At() != want || p.Err() != nil {
				t.Fatalf("pass %d Seek(%d) = %d, %v, want %d", pass, target, p.At(), p.Err(), want)
			}
		}
		if p.Next() || p.Err() != nil || endpoint.IndexGets.Load() != before {
			t.Fatalf("cached postings made a GET or failed: %v", p.Err())
		}
	}
	before := endpoint.IndexGets.Load()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	p, err := newRangedPostings(ctx, o, start, int64(len(record)-4))
	if err == nil {
		p.Next()
		err = p.Err()
	}
	if !errors.Is(err, context.Canceled) || endpoint.IndexGets.Load() != before {
		t.Fatalf("cancelled seek: %v", err)
	}
}
