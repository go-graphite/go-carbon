package prompart

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/testutil/s3fixture"
	"github.com/go-graphite/go-carbon/mimirblocks"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

type historyIndexBlock struct {
	ID    string `json:"block_id"`
	Start int64  `json:"min_time"`
	End   int64  `json:"max_time"`
}

type historyIndexMark struct {
	ID   string `json:"block_id"`
	Time int64  `json:"deletion_time"`
}

func publishHistoryIndex(t *testing.T, dir string, version int, updated time.Time, blocks []historyIndexBlock, marks ...historyIndexMark) {
	t.Helper()
	name := filepath.Join(dir, "bucket-index.json.gz")
	f, err := os.Create(name + ".new")
	if err != nil {
		t.Fatal(err)
	}
	gz := gzip.NewWriter(f)
	err = json.NewEncoder(gz).Encode(struct {
		Version int                 `json:"version"`
		Updated int64               `json:"updated_at"`
		Blocks  []historyIndexBlock `json:"blocks"`
		Marks   []historyIndexMark  `json:"block_deletion_marks"`
	}{version, updated.Unix(), blocks, marks})
	if err := errors.Join(err, gz.Close(), f.Close()); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(name+".new", name); err != nil {
		t.Fatal(err)
	}
}

func createHistoryBlock(t *testing.T, dir string, id byte, metric string, at int64) historyIndexBlock {
	t.Helper()
	block := writeSourceBlockID(t, ulid.ULID{15: id}, blockBounds{at, at + 1}, []testSeries{{
		labels: []prom.Label{{Name: prom.NameLabel, Value: metric}},
		chunks: []chunks.Meta{floatChunk(t, chunkenc.NewXORChunk(), pointBits{at, 0})},
	}}, nil)
	if err := os.Rename(block, filepath.Join(dir, filepath.Base(block))); err != nil {
		t.Fatal(err)
	}
	return historyIndexBlock{ID: filepath.Base(block), Start: at, End: at + 1}
}

func requireHistoryMetrics(t *testing.T, reader *HistoryReader, req prom.SelectRequest, want ...string) {
	t.Helper()
	rows, err := reader.SelectWithLimits(t.Context(), req, prom.QueryLimits{})
	if err != nil {
		t.Fatal(err)
	}
	got := make([]string, len(rows))
	for i, row := range rows {
		got[i] = row.Labels.Get(prom.NameLabel)
		if len(row.Samples) != 1 {
			t.Fatalf("samples for %s = %v", got[i], row.Samples)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("metrics = %v, want %v", got, want)
	}
	req.Label = prom.NameLabel
	if got, err := reader.DiscoverLabels(t.Context(), req, prom.QueryLimits{}); err != nil || !slices.Equal(got, want) {
		t.Fatalf("label values = %v, %v, want %v", got, err, want)
	}
}

// spec: A history mount with a 1-second refresh interval publishes no changed inventory before the first tick and publishes it on that tick.
func TestPerfHistoryRefreshInterval(t *testing.T) {
	dir := t.TempDir()
	first := createHistoryBlock(t, dir, 1, "first", 10)
	second := createHistoryBlock(t, dir, 2, "second", 20)
	synctest.Test(t, func(t *testing.T) {
		publishHistoryIndex(t, dir, 1, time.Now(), []historyIndexBlock{first})
		reader, err := OpenHistorySources(t.Context(), map[string]HistorySource{
			testTenant: {FileBucket: dir, Sync: mimirblocks.SyncConfig{SyncInterval: time.Second}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := reader.Close(); err != nil {
				t.Error(err)
			}
		}()
		synctest.Wait()
		publishHistoryIndex(t, dir, 2, time.Now(), []historyIndexBlock{first, second})
		time.Sleep(999 * time.Millisecond)
		synctest.Wait()
		request := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 30}
		requireHistoryMetrics(t, reader, request, "first")
		time.Sleep(time.Millisecond)
		synctest.Wait()
		requireHistoryMetrics(t, reader, request, "first", "second")
	})
}

func TestHistorySyncTransitions(t *testing.T) {
	dir := t.TempDir()
	first := createHistoryBlock(t, dir, 1, "first", 10)
	second := createHistoryBlock(t, dir, 2, "second", 20)
	compacted := createHistoryBlock(t, dir, 3, "second", 20)
	synctest.Test(t, func(t *testing.T) {
		interval := time.Second
		publishHistoryIndex(t, dir, 1, time.Now(), []historyIndexBlock{first})
		reader, err := OpenHistorySources(t.Context(), map[string]HistorySource{
			testTenant: {FileBucket: dir, Sync: mimirblocks.SyncConfig{
				SyncInterval: interval, DeletionDelay: 3 * interval, MaxIndexAge: time.Minute,
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := reader.Close(); err != nil {
				t.Error(err)
			}
		}()
		req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 30}
		tick := func() {
			time.Sleep(interval)
			synctest.Wait()
		}
		requireHistoryMetrics(t, reader, req, "first")
		version := reader.CacheVersion(testTenant, 0)
		if version == "" || version == reader.CacheVersion(testTenant, 1) {
			t.Fatal("snapshot version missing or independent of the sample limit")
		}
		publishHistoryIndex(t, dir, 2, time.Now(), []historyIndexBlock{first})
		tick()
		if got := reader.CacheVersion(testTenant, 0); got != version {
			t.Fatal("a refresh of the same visible blocks changed the version")
		}
		changed := func() {
			t.Helper()
			next := reader.CacheVersion(testTenant, 0)
			if next == "" || next == version {
				t.Fatal("visible inventory change did not change the cache version")
			}
			version = next
		}
		initial := reader.tenants[testTenant].live.current.snapshot.Blocks[0]
		all := []historyIndexBlock{first, second}
		publishHistoryIndex(t, dir, 2, time.Now(), all)
		tick()
		requireHistoryMetrics(t, reader, req, "first", "second")
		changed()
		if reader.tenants[testTenant].live.current.snapshot.Blocks[0] != initial {
			t.Fatal("refresh reopened an unchanged block")
		}

		entered, resume := make(chan struct{}), make(chan struct{})
		finished := make(chan error, 1)
		defer func() {
			close(resume)
			if err := <-finished; err != nil {
				t.Errorf("query spanning the refresh failed: %v", err)
			}
			if reader.tenants[testTenant].live.blockRefs[initial] != 0 {
				t.Error("dropped block was still referenced after its last query")
			}
		}()
		go func() {
			finished <- reader.visitSelect(t.Context(), req, &queryAccounting{}, func(sets []storage.SeriesSet) error {
				close(entered)
				<-resume
				// This oldest lease still owns first after several later
				// publications. Its file has been unlinked in the meantime.
				if _, err := initial.Labels(t.Context(), prom.NameLabel); err != nil {
					return err
				}
				_, err := collectSelectRows(t.Context(), sets, req, false, nil)
				return err
			})
		}()
		select {
		case <-entered:
		case err := <-finished:
			finished <- err
			t.Fatalf("query failed before acquiring its generation: %v", err)
		}

		mark := historyIndexMark{ID: first.ID, Time: time.Now().Unix()}
		publishHistoryIndex(t, dir, 2, time.Now(), all, mark)
		tick()
		requireHistoryMetrics(t, reader, req, "first", "second")
		changed()
		cacheCtx, pinned, release := reader.BeginCacheRead(t.Context(), testTenant, req.End, 0)
		if release == nil {
			t.Fatal("missing snapshot lease")
		}
		defer release()
		if pinned != version {
			t.Fatal("pinned and current versions disagree")
		}
		for range 3 {
			tick()
		}
		requireHistoryMetrics(t, reader, req, "second")
		changed()
		rows, err := reader.SelectWithLimits(cacheCtx, req, prom.QueryLimits{})
		if err != nil || len(rows) != 2 {
			t.Fatalf("pinned Select followed the refreshed snapshot: %v, %v", rows, err)
		}
		publishHistoryIndex(t, dir, 2, time.Now(), []historyIndexBlock{first, compacted}, mark)
		tick()
		requireHistoryMetrics(t, reader, req, "second")
		changed()
		publishHistoryIndex(t, dir, 2, time.Now(), all, mark)
		tick()
		if err := os.RemoveAll(filepath.Join(dir, first.ID)); err != nil {
			t.Fatal(err)
		}
		tick()
		requireHistoryMetrics(t, reader, req, "second")

		publishHistoryIndex(t, dir, 2, time.Now().Add(-2*time.Minute), all, mark)
		tick()
		var stale *mimirblocks.StaleBucketIndexError
		if rows, err := reader.SelectWithLimits(t.Context(), req, prom.QueryLimits{}); !errors.As(err, &stale) || len(rows) != 0 {
			t.Fatalf("stale index yielded %v, %v", rows, err)
		}
		if got := reader.CacheVersion(testTenant, 0); got != "" {
			t.Fatalf("stale index validated as %q", got)
		}
		publishHistoryIndex(t, dir, 2, time.Now(), all, mark)
		tick()
		requireHistoryMetrics(t, reader, req, "second")

		if err := os.WriteFile(filepath.Join(dir, "bucket-index.json.gz"), []byte("damaged"), 0600); err != nil {
			t.Fatal(err)
		}
		tick()
		requireHistoryMetrics(t, reader, req, "second")
		time.Sleep(61 * interval)
		synctest.Wait()
		if rows, err := reader.SelectWithLimits(t.Context(), req, prom.QueryLimits{}); !errors.As(err, &stale) || len(rows) != 0 {
			t.Fatalf("retained corrupt index exceeded maximum age: %v, %v", rows, err)
		}
		if err := os.Remove(filepath.Join(dir, "bucket-index.json.gz")); err != nil {
			t.Fatal(err)
		}
		tick()
		requireHistoryMetrics(t, reader, req)
	})
}

func TestHistorySyncS3ReusesBlocksAndFallsBack(t *testing.T) {
	objects := t.TempDir()
	dir := filepath.Join(objects, "test", "tenant")
	if err := os.MkdirAll(filepath.Join(dir, "markers"), 0700); err != nil {
		t.Fatal(err)
	}
	first := createHistoryBlock(t, dir, 1, "first", 10)
	second := createHistoryBlock(t, dir, 2, "second", 20)
	now := time.Now()
	publishHistoryIndex(t, dir, 2, now, []historyIndexBlock{first})
	endpoint := s3fixture.Open(t, objects)
	s3 := mimirblocks.S3Config{
		Client: endpoint.Client, Bucket: "test", Prefix: "tenant",
		CacheDir: t.TempDir(), HeaderCacheBytes: 1 << 20, PageCacheBytes: 1 << 20,
		DiskPageCacheBytes: 1 << 20,
	}
	reader, err := OpenHistorySources(t.Context(), map[string]HistorySource{
		testTenant: {S3Bucket: &s3, IndexLookupCacheBytes: 1 << 20, Sync: mimirblocks.SyncConfig{
			SyncInterval: time.Hour, ScanIfIndexMissing: true,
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
	firstBlock := live.current.snapshot.Blocks[0]
	// The optional sections copy is disabled so only refresh can add GETs.
	reads := endpoint.IndexGets.Load()
	live.refresh(t.Context(), now)
	if live.current.snapshot.Blocks[0] != firstBlock || endpoint.IndexGets.Load() != reads {
		t.Fatal("refresh reopened a retained S3 block")
	}
	index := filepath.Join(dir, "bucket-index.json.gz")
	if err := os.Remove(index); err != nil {
		t.Fatal(err)
	}
	req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 30}
	live.refresh(t.Context(), now)
	requireHistoryMetrics(t, reader, req, "first", "second")
	for _, mark := range []struct {
		id, path string
	}{
		{first.ID, filepath.Join("markers", first.ID+"-deletion-mark.json")},
		{second.ID, filepath.Join(second.ID, "deletion-mark.json")},
	} {
		raw, err := json.Marshal(map[string]any{"id": mark.id, "version": 1, "deletion_time": now.Add(-time.Minute).Unix()})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, mark.path), raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	live.refresh(t.Context(), now)
	requireHistoryMetrics(t, reader, req)
	tenantMark := filepath.Join(dir, "markers", "tenant-deletion-mark.json")
	if err := os.WriteFile(tenantMark, []byte(`{"deletion_time":1}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, second.ID, "deletion-mark.json")); err != nil {
		t.Fatal(err)
	}
	live.refresh(t.Context(), now)
	requireHistoryMetrics(t, reader, req) // A scan cannot resurrect a deleted tenant.
	publishHistoryIndex(t, dir, 1, now, []historyIndexBlock{second})
	live.refresh(t.Context(), now)
	requireHistoryMetrics(t, reader, req, "second") // A published index is still authoritative.
}

func TestHistorySyncCorruptStartupRecovers(t *testing.T) {
	dir := t.TempDir()
	block := createHistoryBlock(t, dir, 1, "first", 10)
	if err := os.WriteFile(filepath.Join(dir, "bucket-index.json.gz"), []byte("not gzip"), 0600); err != nil {
		t.Fatal(err)
	}
	reader, err := OpenHistorySources(t.Context(), map[string]HistorySource{
		testTenant: {FileBucket: dir, Sync: mimirblocks.SyncConfig{SyncInterval: time.Hour}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()
	req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 20}
	var corrupt *mimirblocks.CorruptBucketIndexError
	if rows, err := reader.SelectWithLimits(t.Context(), req, prom.QueryLimits{}); !errors.As(err, &corrupt) || len(rows) != 0 {
		t.Fatalf("corrupt index yielded %v, %v", rows, err)
	}
	now := time.Now()
	publishHistoryIndex(t, dir, 2, now, []historyIndexBlock{block})
	reader.tenants[testTenant].live.refresh(context.Background(), now)
	requireHistoryMetrics(t, reader, req, "first")
}
