package mimirblocks

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/testutil/s3fixture"
	"github.com/oklog/ulid/v2"
)

type testHTTPClient func(*http.Request) (*http.Response, error)

func (f testHTTPClient) Do(r *http.Request) (*http.Response, error) { return f(r) }

type lazyFixture struct {
	cfg   S3Config
	dir   string
	files []blockFiles
}

func newLazyFixture(t *testing.T, count int, metric string, intercept func(*http.Request) error) lazyFixture {
	t.Helper()
	root := t.TempDir()
	dir := filepath.Join(root, "bucket", "tenant")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	endpoint := s3fixture.Open(t, root)
	cfg := S3Config{
		Client: endpoint.Client, Bucket: "bucket", Prefix: "tenant", CacheDir: t.TempDir(),
		HeaderCacheBytes: 64 << 10, IndexSectionsCacheBytes: 1 << 20, BlockOpenConcurrency: 2,
	}
	if intercept != nil {
		client := cfg.Client.HTTPClient
		cfg.Client.HTTPClient = testHTTPClient(func(r *http.Request) (*http.Response, error) {
			if err := intercept(r); err != nil {
				return nil, err
			}
			return client.Do(r)
		})
	}
	f := lazyFixture{cfg: cfg, dir: dir}
	var entries []map[string]any
	for i := range count {
		id := ulid.ULID{15: byte(i + 1)}.String()
		start := int64(i) * 10
		destination := filepath.Join(dir, id)
		donor := s3TestBlock(t, root, fmt.Sprintf("%s%d", metric, i))
		if err := os.Rename(filepath.Dir(donor), destination); err != nil {
			t.Fatal(err)
		}
		meta := fmt.Sprintf(`{"ulid":%q,"version":1,"minTime":%d,"maxTime":%d}`, id, start, start+10)
		if err := os.WriteFile(filepath.Join(destination, "meta.json"), []byte(meta), 0600); err != nil {
			t.Fatal(err)
		}
		f.files = append(f.files, blockFiles{id: id, min: start, max: start + 10})
		entries = append(entries, map[string]any{"block_id": id, "min_time": start, "max_time": start + 10})
	}
	raw, err := os.Create(filepath.Join(dir, bucketIndexKey))
	if err != nil {
		t.Fatal(err)
	}
	gz := gzip.NewWriter(raw)
	if err := errors.Join(json.NewEncoder(gz).Encode(map[string]any{
		"version": 2, "updated_at": time.Now().Unix(), "blocks": entries,
	}), gz.Close(), raw.Close()); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f lazyFixture) open(t *testing.T) (*BlockSource, *BlockSnapshot) {
	t.Helper()
	s, err := OpenBlockSource(t.Context(), "", &f.cfg, SyncConfig{SyncInterval: time.Hour}, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	snapshot, err := s.Sync(t.Context(), nil, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return s, snapshot
}

func lazyMetric(t *testing.T, b *Block, want string) {
	t.Helper()
	got, err := b.Labels(t.Context(), "__name__")
	if err != nil || !slices.Equal(got, []string{want}) {
		t.Fatalf("labels = %v, %v; want %q", got, err, want)
	}
}

func TestLazyBlockFirstUseAndRetry(t *testing.T) {
	var requests []string
	var mu sync.Mutex
	f := newLazyFixture(t, 3, "series", func(r *http.Request) error {
		if r.Method == http.MethodHead && strings.HasSuffix(r.URL.Path, "/index") {
			mu.Lock()
			requests = append(requests, r.URL.Path)
			mu.Unlock()
		}
		return nil
	})
	source, snapshot := f.open(t)
	mu.Lock()
	initial := len(requests)
	mu.Unlock()
	if initial != 0 {
		t.Fatal("snapshot opened a block before demand")
	}
	for _, b := range snapshot.Blocks {
		if b.Overlaps(11, 12) {
			lazyMetric(t, b, "series1")
		}
	}
	mu.Lock()
	first := slices.Clone(requests)
	mu.Unlock()
	if len(first) != 1 || !strings.Contains(first[0], f.files[1].id) {
		t.Fatalf("one-block query opened %v", first)
	}

	name := filepath.Join(f.dir, f.files[0].id, "index")
	if err := os.Rename(name, name+".offline"); err != nil {
		t.Fatal(err)
	}
	if got, err := snapshot.Blocks[0].Labels(t.Context(), "__name__"); err != nil || len(got) != 0 {
		t.Fatalf("missing block returned %v, %v", got, err)
	}
	lazyMetric(t, snapshot.Blocks[1], "series1")
	if err := os.Rename(name+".offline", name); err != nil {
		t.Fatal(err)
	}
	next, err := source.Sync(t.Context(), snapshot, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	lazyMetric(t, next.Blocks[0], "series0")
}

// spec: Concurrent first queries to the same uncached Mimir history block share 1 open.
func TestPerfLazyBlockConcurrentQueriesShareOpen(t *testing.T) {
	head := make(chan struct{}, 4)
	proceed := make(chan struct{})
	var release sync.Once
	f := newLazyFixture(t, 1, "series", func(r *http.Request) error {
		if r.Method == http.MethodHead && strings.HasSuffix(r.URL.Path, "/index") {
			head <- struct{}{}
			select {
			case <-proceed:
			case <-r.Context().Done():
				return r.Context().Err()
			}
		}
		return nil
	})
	s, snapshot := f.open(t)
	defer release.Do(func() { close(proceed) })
	ctx, cancel := context.WithTimeout(t.Context(), 750*time.Millisecond)
	defer cancel()
	results := make(chan error, 4)
	for range cap(results) {
		go func() {
			values, err := snapshot.Blocks[0].Labels(ctx, "__name__")
			if err == nil && !slices.Equal(values, []string{"series0"}) {
				err = fmt.Errorf("wrong values %v", values)
			}
			results <- err
		}()
	}
	select {
	case <-head:
	case <-ctx.Done():
		t.Fatal("no open reached the fake bucket")
	}
	s.lazy.mu.Lock()
	open := s.lazy.blocks[f.files[0].id]
	s.lazy.mu.Unlock()
	if open == nil {
		t.Fatal("no shared open")
	}
	release.Do(func() { close(proceed) })
	for range cap(results) {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if len(head) != 0 {
		t.Fatalf("concurrent query issued %d duplicate HEADs", len(head))
	}
}

// spec: Mimir history overlaps block opens during Select without exceeding the fixture's 2 open slots.
func TestPerfVisitOpenBlocksSharesWarmOpenWithinBound(t *testing.T) {
	started := make(chan string, 4)
	proceed := make(chan struct{})
	f := newLazyFixture(t, 3, "series", func(r *http.Request) error {
		if r.Method == http.MethodHead && strings.HasSuffix(r.URL.Path, "/index") {
			started <- r.URL.Path
			select {
			case <-proceed:
			case <-r.Context().Done():
				return r.Context().Err()
			}
		}
		return nil
	})
	s, snapshot := f.open(t)
	var release sync.Once
	defer release.Do(func() { close(proceed) })
	ctx, cancel := context.WithTimeout(t.Context(), 750*time.Millisecond)
	defer cancel()
	readStart := func(index int) {
		t.Helper()
		select {
		case key := <-started:
			if !strings.Contains(key, f.files[index].id) {
				t.Fatalf("open %d reached %s", index, key)
			}
		case <-ctx.Done():
			t.Fatalf("no open for block %d", index)
		}
	}
	warming := make(chan struct{})
	go func() {
		defer close(warming)
		s.lazy.warmBlocks(ctx, snapshot.Blocks[1:2])
	}()
	readStart(1)
	var visited []string
	finished := make(chan error, 1)
	go func() {
		finished <- VisitOpenBlocks(ctx, snapshot.Blocks, 0, 29, func(b *Block) error {
			values, err := b.Labels(ctx, "__name__")
			visited = append(visited, values...)
			return err
		})
	}()
	readStart(0)
	if active := len(s.lazy.slots); active != 2 {
		t.Fatalf("%d active opens, want 2", active)
	}
	release.Do(func() { close(proceed) })
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	<-warming
	readStart(2)
	if len(started) != 0 || !slices.Equal(visited, []string{"series0", "series1", "series2"}) {
		t.Fatalf("visited %v with %d extra opens", visited, len(started))
	}
}

func TestVisitOpenBlocksWithTightHeaderBudget(t *testing.T) {
	f := newLazyFixture(t, 4, "series", nil)
	_, snapshot := f.open(t)
	var allHeaders int64
	for i, b := range snapshot.Blocks {
		lazyMetric(t, b, fmt.Sprintf("series%d", i))
		allHeaders += b.lazy.resident.Load().entry.size
	}
	f.cfg.CacheDir = t.TempDir()
	budget := allHeaders - 1
	f.cfg.HeaderCacheBytes = budget
	f.cfg.BlockOpenConcurrency = 4
	s, snapshot := f.open(t)
	ctx, cancel := context.WithTimeout(t.Context(), 750*time.Millisecond)
	defer cancel()
	var visited []string
	err := VisitOpenBlocks(ctx, snapshot.Blocks, 0, 39, func(b *Block) error {
		s.lazy.mu.Lock()
		bytes := s.lazy.headerBytes
		s.lazy.mu.Unlock()
		if bytes > budget {
			return fmt.Errorf("header bytes %d exceed budget %d", bytes, budget)
		}
		names, err := b.Labels(ctx, "__name__")
		visited = append(visited, names...)
		return err
	})
	if err != nil || !slices.Equal(visited, []string{"series0", "series1", "series2", "series3"}) {
		t.Fatalf("visited %v under a %d-byte budget: %v", visited, budget, err)
	}
}

func TestLazyBlockWarmsNewestFirstWithinBound(t *testing.T) {
	started := make(chan string, 3)
	proceed := make(chan struct{})
	f := newLazyFixture(t, 3, "series", func(r *http.Request) error {
		if r.Method == http.MethodHead && strings.HasSuffix(r.URL.Path, "/index") {
			started <- r.URL.Path
			select {
			case <-proceed:
			case <-r.Context().Done():
				return r.Context().Err()
			}
		}
		return nil
	})
	s, snapshot := f.open(t)
	ctx, cancel := context.WithTimeout(t.Context(), 750*time.Millisecond)
	defer cancel()
	defer close(proceed)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.lazy.warmBlocks(ctx, snapshot.Blocks)
	}()
	for i := len(f.files) - 1; i >= 0; i-- {
		select {
		case key := <-started:
			if !strings.Contains(key, f.files[i].id) {
				t.Fatalf("warm order at %d: %s", i, key)
			}
		case <-ctx.Done():
			t.Fatal("warm open did not reach fake bucket")
		}
		if active := len(s.lazy.slots); active != 1 {
			t.Fatalf("warm open occupied %d slots, want one of two", active)
		}
		proceed <- struct{}{}
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("warming did not finish")
	}
}

func TestLazyBlockCacheEvictsLRUAndReopens(t *testing.T) {
	metric := strings.Repeat("x", 700)
	f := newLazyFixture(t, 3, metric, nil)
	f.cfg.IndexSectionsCacheBytes = 0
	s, snapshot := f.open(t)
	lazyMetric(t, snapshot.Blocks[0], metric+"0")
	lazyMetric(t, snapshot.Blocks[1], metric+"1")
	cache := s.lazy
	cache.mu.Lock()
	cache.cfg.HeaderCacheBytes = cache.headerBytes
	first := cache.blocks[f.files[0].id]
	second := cache.blocks[f.files[1].id]
	cache.mu.Unlock()
	lazyMetric(t, snapshot.Blocks[0], metric+"0")
	lazyMetric(t, snapshot.Blocks[2], metric+"2")
	cache.mu.Lock()
	retained := cache.blocks[f.files[0].id] == first
	evicted := cache.blocks[f.files[1].id] == nil
	within := cache.headerBytes <= cache.cfg.HeaderCacheBytes
	cache.mu.Unlock()
	if !retained || !evicted || !within {
		t.Fatalf("retained=%t, evicted=%t, within budget=%t", retained, evicted, within)
	}
	if _, err := os.Stat(filepath.Join(cache.dir, second.entry.name)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("evicted header still exists: %v", err)
	}
	lazyMetric(t, snapshot.Blocks[1], metric+"1")
	cache.mu.Lock()
	reopened := cache.blocks[f.files[1].id]
	cache.mu.Unlock()
	if reopened == nil || reopened == second {
		t.Fatal("evicted block was not reopened")
	}
}

func TestLazyBlockResidentVisitDoesNotWaitForCache(t *testing.T) {
	f := newLazyFixture(t, 1, "series", nil)
	s, snapshot := f.open(t)
	block := snapshot.Blocks[0]
	lazyMetric(t, block, "series0")

	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	finished := make(chan error, 1)
	s.lazy.mu.Lock()
	defer s.lazy.mu.Unlock()
	changed := s.lazy.changed
	go func() {
		finished <- block.WithOpen(ctx, func(b *Block) error {
			if b == block || b.index == nil {
				return errors.New("visit did not receive an opened block")
			}
			return nil
		})
	}()
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("resident visit waited for the cache mutex")
	}
	if changed != s.lazy.changed {
		t.Fatal("resident visit signalled cache admission with no waiters")
	}
}

func TestLazyBlockDemandSharesWarmOpen(t *testing.T) {
	started := make(chan struct{}, 2)
	proceed := make(chan struct{})
	f := newLazyFixture(t, 2, "series", func(r *http.Request) error {
		if r.Method == http.MethodHead && strings.HasSuffix(r.URL.Path, "/index") &&
			strings.Contains(r.URL.Path, ulid.ULID{15: 2}.String()) {
			started <- struct{}{}
			select {
			case <-proceed:
			case <-r.Context().Done():
				return r.Context().Err()
			}
		}
		return nil
	})
	s, snapshot := f.open(t)
	ctx, cancel := context.WithTimeout(t.Context(), 750*time.Millisecond)
	defer cancel()
	var release sync.Once
	defer release.Do(func() { close(proceed) })
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		s.lazy.warmBlocks(ctx, snapshot.Blocks)
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("warming did not reach the newest block")
	}
	newest := snapshot.Blocks[1].lazy
	s.lazy.mu.Lock()
	warming := s.lazy.blocks[newest.files.id]
	s.lazy.mu.Unlock()
	joined, err := s.lazy.findOrStart(ctx, newest, false)
	if err != nil {
		t.Fatal(err)
	}
	defer joined.release()
	if joined != warming {
		t.Fatal("demand started a second open")
	}
	if _, err := snapshot.Blocks[0].Labels(ctx, "__name__"); err != nil {
		t.Fatalf("unrelated demand waited for the warming block: %v", err)
	}
	release.Do(func() { close(proceed) })
	if err := s.lazy.waitOpen(ctx, newest.files, joined); err != nil {
		t.Fatal(err)
	}
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal("warming did not finish")
	}
	if len(started) != 0 {
		t.Fatal("duplicate HEAD for newest block")
	}
}
