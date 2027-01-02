package v2daemon

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
)

func compactWriterCacheFixture(t *testing.T) (*journalObjectTestServer, PrometheusConfig, uint64, map[string]string) {
	t.Helper()
	objects, cfg := compactCheckpointTestConfig(t)
	objects.mu.Lock()
	objects.serverTime = time.Unix(1_800_000_000, 0)
	objects.mu.Unlock()
	cfg.RetireJournal = true
	cfg.WriterSealCacheBytes = 1
	var owner string
	var last uint64
	for _, samples := range [][]archiveBitSample{
		{{10, 1 << 63}, {40, archiveTestStale}},
		{{20, 0x7ff800000000003a}, {50, math.Float64bits(5)}},
	} {
		p := openJournalTestStore(t, cfg)
		for _, sample := range samples {
			archiveTestWrite(t, p, sample.ts, sample.bits)
		}
		require(t, p.Close())
		owner, last = fmt.Sprintf("%x", p.id), p.sealed
		dir := filepath.Join(p.parts, promSequence("seal", last))
		_, err := os.Stat(filepath.Join(dir, "remote"))
		require(t, err)
		bytes, err := promWriterSealBytes(dir)
		require(t, err)
		if bytes != 0 || p.writerCache.bytes > p.writerCache.budget {
			t.Fatalf("seal %d retains %d bytes, cache charge %d/%d", last, bytes, p.writerCache.bytes, p.writerCache.budget)
		}
	}
	return objects, cfg, last, retirementSourceKeys(objects.snapshot(), owner, last)
}

func TestPrometheusCompactCatalogWithWriterSealCache(t *testing.T) {
	objects, cfg, last, sourceKeys := compactWriterCacheFixture(t)
	rejected := make(chan struct{}, 1)
	setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, _ []byte, persist func()) {
		if r.URL.Path != "/archive/"+compactTestPointer {
			persist()
			return
		}
		journalObjectError(w, 403, "AccessDenied")
		select {
		case rejected <- struct{}{}:
		default:
		}
	})

	read := cfg.BlockS3.Read
	read.CachePath, read.CacheBytes = t.TempDir(), 1<<20
	oldReader, err := prompart.OpenS3Reader(t.Context(), read, prompart.ReaderOptions{})
	require(t, err)
	t.Cleanup(func() { _ = oldReader.Close() })
	// Populate the old reader's disk cache and record the replies from
	// the original, unmerged seal objects.
	loose := retirementReplies(t, oldReader)
	require(t, oldReader.Close())

	var payload uint64
	for key, object := range objects.snapshot() {
		switch sourceKeys[key] {
		case "descriptor", "data", "index", "membership", "late":
			payload += (uint64(len(object.data)) + 4095) &^ 4095
		}
	}
	if payload == 0 {
		t.Fatal("fixture has no canonical payload")
	}
	fast := cfg
	stage := filepath.Join(cfg.Path, "prometheus", ".compact-inputs")
	fast.Archive = &PrometheusArchivePolicy{
		Interval: time.Millisecond,
		MinAge:   2 * time.Hour,
		now:      func() time.Time { return time.Unix(1_800_000_000, 0) },
		stage: func(at string) {
			if at != "before-rename" {
				return
			}
			seals, err := os.ReadDir(stage)
			if err != nil {
				t.Error(err)
				return
			}
			var held uint64
			for _, seal := range seals {
				n, err := promWriterSealBytes(filepath.Join(stage, seal.Name()))
				if err != nil {
					t.Error(err)
				}
				held += n
			}
			if len(seals) != 2 || held != payload {
				t.Errorf("merge stages %d seals and %d payload bytes, want two seals and %d bytes", len(seals), held, payload)
			}
		},
	}
	p := openJournalTestStore(t, fast)
	select {
	case <-rejected:
	case <-time.After(2 * time.Second):
		t.Fatal("compact publication did not reach the catalog commit")
	}
	before := retirementReplies(t, p.Reader())
	if !slices.Equal(before, loose) {
		t.Fatal("compact merge changed loose-reader HTTP statuses or wire bytes")
	}
	require(t, p.Close())
	if p.writerCache.bytes > p.writerCache.budget || len(objects.snapshot()[compactTestPointer].data) != 0 {
		t.Fatal("a rejected catalog commit changed the cache bound or catalog pointer")
	}
	if _, err := os.Stat(p.checkpointDir(2)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("test needs a pruned checkpoint link: %v", err)
	}
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("merge scratch survived the archive build: %v", err)
	}

	// Simulate staging left by a process that exited during a later merge.
	require(t, os.MkdirAll(filepath.Join(stage, "partial"), 0700))
	setCheckpointTestHook(objects, nil)
	objects.mu.Lock()
	objects.gets = nil
	objects.mu.Unlock()
	p = openJournalTestStore(t, cfg)
	base := waitCompactCheckpoint(t, p, last)
	if base.Through != last || base.FirstLoose != last+1 {
		t.Fatalf("unexpected compact checkpoint: %+v", base)
	}
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("restart did not remove merge scratch: %v", err)
	}
	objects.mu.Lock()
	gets := slices.Clone(objects.gets)
	objects.mu.Unlock()
	for _, key := range gets {
		if sourceKeys[key] == "data" {
			t.Fatalf("catalog retry fetched an already merged seal payload: %q", key)
		}
	}
	if got := retirementReplies(t, p.Reader()); !slices.Equal(got, before) {
		t.Fatal("old-disk owner changed HTTP statuses or wire bytes")
	}
	require(t, p.Close())
	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	if got := retirementReplies(t, p.Reader()); !slices.Equal(got, before) {
		t.Fatal("fresh owner changed HTTP statuses or wire bytes")
	}
	// The cold owner starts after the compact base and has no older
	// native directories to establish the first ordinal of its new seal.
	archiveTestWrite(t, p, 60, math.Float64bits(6))
	require(t, p.Close())
	if p.writerCache.bytes > p.writerCache.budget {
		t.Fatalf("fresh owner left cache charge %d/%d", p.writerCache.bytes, p.writerCache.budget)
	}

	for _, withOldCache := range []bool{false, true} {
		readerCfg := read
		readerCfg.CatalogPrefix = compactTestPrefix
		// Query only the published extent. The fresh owner added a loose
		// seal above the extent after the reference replies were collected.
		readerCfg.BlockUploadsPrefix = ""
		if !withOldCache {
			readerCfg.CachePath = t.TempDir()
		}
		reader, err := prompart.OpenS3Reader(t.Context(), readerCfg, prompart.ReaderOptions{})
		require(t, err)
		got := retirementReplies(t, reader)
		require(t, reader.Close())
		if !slices.Equal(got, before) {
			t.Fatalf("catalog reader with old cache %t changed HTTP statuses or wire bytes", withOldCache)
		}
	}
}

func TestPrometheusCompactCatalogRejectsInvalidEvictedInput(t *testing.T) {
	objects, cfg, last, sourceKeys := compactWriterCacheFixture(t)
	p := openJournalTestStore(t, cfg)
	slot := fmt.Sprintf("prom-pub-v1/committed-seals/blocks/%x/%020d", p.id, last)
	dataPrefix := fmt.Sprintf("prom-pub-v1/%x/data/", slot)
	var dataKey string
	for key := range sourceKeys {
		if strings.HasPrefix(key, dataPrefix) {
			dataKey = key
			break
		}
	}
	if dataKey == "" {
		t.Fatal("fixture has no canonical data object for the second seal")
	}
	original := objects.snapshot()[dataKey]
	dir := filepath.Join(p.archive.dir, promSequence("archive", last))
	if len(p.archive.recent) != 2 {
		t.Fatalf("recovered %d loose seals, want two", len(p.archive.recent))
	}
	for _, test := range []struct {
		name string
		want error
	}{
		{"missing", prompart.ErrS3Incomplete},
		{"corrupt", prompart.ErrS3Corrupt},
	} {
		t.Run(test.name, func(t *testing.T) {
			objects.mu.Lock()
			if test.want == prompart.ErrS3Incomplete {
				delete(objects.objects, dataKey)
			} else {
				corrupt := original
				corrupt.data = slices.Clone(original.data)
				corrupt.data[len(corrupt.data)-1] ^= 1
				sum := sha256.Sum256(corrupt.data)
				corrupt.checksum = base64.StdEncoding.EncodeToString(sum[:])
				objects.objects[dataKey] = corrupt
			}
			objects.mu.Unlock()
			t.Cleanup(func() { objects.replaceCatalogTestObject(dataKey, original) })

			view, committed, err := p.buildCachedArchive(t.Context(), dir, p.archive.recent)
			require(t, view.Close())
			if committed || !errors.Is(err, test.want) {
				t.Fatalf("invalid evicted input: archive committed %t, error %v", committed, err)
			}
			for _, path := range []string{dir, p.cachedArchiveInputsDir()} {
				if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("failed merge left %q: %v", path, err)
				}
			}
			if p.archive.compact.target.Load() != 0 || len(objects.snapshot()[compactTestPointer].data) != 0 {
				t.Fatal("invalid source input advanced compact publication")
			}
		})
	}
}

// spec: A warm compact writer restoring a retained base makes 0 remote body reads for that base.
func TestPerfPrometheusCompactCatalogReusesWriterFiles(t *testing.T) {
	objects, cfg := compactCheckpointTestConfig(t)
	cfg.WriterSealCacheBytes = 1 << 20
	writeCompactTestSeal(t, cfg, archiveBitSample{10, 1 << 63})
	last := writeCompactTestSeal(t, cfg, archiveBitSample{20, archiveTestStale})
	cfg.Archive = &PrometheusArchivePolicy{Interval: time.Hour}
	p := openJournalTestStore(t, cfg)
	p.blockPublication.stop()
	loose := retirementReplies(t, p.Reader())
	owner := fmt.Sprintf("%x", p.id)
	sourceKeys := retirementSourceKeys(objects.snapshot(), owner, last)
	objects.mu.Lock()
	objects.gets = nil
	objects.mu.Unlock()

	if len(p.archive.recent) != 2 {
		t.Fatalf("recovered %d loose seals, want two", len(p.archive.recent))
	}
	dir := filepath.Join(p.archive.dir, promSequence("archive", last))
	view, committed, err := p.buildCachedArchive(t.Context(), dir, p.archive.recent)
	require(t, err)
	require(t, view.Close())
	if !committed {
		t.Fatal("did not commit the archive")
	}
	p.archive.compact.target.Store(last)
	require(t, p.publishCompletedArchives(t.Context()))
	require(t, p.publishCompactCheckpoint(t.Context()))
	base := p.journalLease.CheckpointFrontier().Base
	if !base.Compact || base.Catalog.Through != last {
		t.Fatalf("expected a committed compact checkpoint, got %+v", base)
	}

	// There was no origin read of native inputs or the newly written base.
	// The catalog closure may read its payload when HEAD lacks a checksum.
	objects.mu.Lock()
	gets := slices.Clone(objects.gets)
	objects.gets = nil
	objects.mu.Unlock()
	for _, key := range gets {
		switch sourceKeys[key] {
		case "manifest", "descriptor", "data", "index", "membership", "late":
			t.Fatalf("warm merge fetched its local %q", key)
		}
		if strings.HasPrefix(key, "prom-intake-checkpoint-base-v1/") {
			t.Fatalf("warm publisher fetched the checkpoint image %q", key)
		}
	}

	full, err := p.readWriterFullCheckpoint(t.Context(), base)
	require(t, err)
	full.image.close()
	objects.mu.Lock()
	gets = slices.Clone(objects.gets)
	objects.gets = nil
	objects.mu.Unlock()
	if len(gets) != 0 {
		t.Fatalf("warm writer fetched a base it held locally: %v", gets)
	}
	// The origin still wins over a damaged local checkpoint cache.
	if _, err := os.Stat(filepath.Join(p.checkpoints, promFullCheckpointName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("publishing a base changed the offline recovery snapshot: %v", err)
	}
	cache := filepath.Join(p.checkpoints, promWriterFullCheckpointName)
	require(t, os.WriteFile(cache, []byte("damaged local cache"), 0600))
	recovered, err := p.readWriterFullCheckpoint(t.Context(), base)
	require(t, err)
	recovered.image.close()
	if recovered.Digest != full.Digest {
		t.Fatal("damaged local checkpoint cache changed the pinned image")
	}
	objects.mu.Lock()
	gotRemote := slices.ContainsFunc(objects.gets, func(key string) bool {
		return strings.HasPrefix(key, "prom-intake-checkpoint-base-v1/")
	})
	objects.mu.Unlock()
	if !gotRemote {
		t.Fatal("corrupt local base did not fall back to origin")
	}
	require(t, p.Close())

	read := cfg.BlockS3.Read
	read.BlockUploadsPrefix = ""
	read.CatalogPrefix = cfg.CompactCatalogPrefix
	r, err := prompart.OpenS3Reader(t.Context(), read, prompart.ReaderOptions{})
	require(t, err)
	defer r.Close()
	if got := retirementReplies(t, r); !slices.Equal(got, loose) {
		t.Fatal("compact reader changed HTTP statuses or wire bytes")
	}
}

// spec: Managed compaction leaves 0 superseded roots and 0 covered seal-cache bytes even with generation expiry disabled.
func TestPerfPrometheusManagedCompactWriterCacheRetiresReclaimedSeals(t *testing.T) {
	testPrometheusManagedCompactWriterCacheRetiresReclaimedSeals(t, false)
}

func TestPrometheusManagedCompactWriterCacheReopen(t *testing.T) {
	testPrometheusManagedCompactWriterCacheRetiresReclaimedSeals(t, true)
}

func testPrometheusManagedCompactWriterCacheRetiresReclaimedSeals(t *testing.T, reopen bool) {
	t.Helper()
	source, cfg, _ := compactReclaimFixture(t, 2, false, compactReclaimTestOptions{inProcess: true})
	cfg.WriterSealCacheBytes = 1 << 20
	mirror, mirrorRead := compactLooseMirror(t, source, &cfg)
	p := openJournalTestStore(t, cfg)
	p.blockPublication.stop()
	fixture := compactExpiryFixture{p: p, cfg: cfg, source: source, mirror: mirror, mirrorRead: mirrorRead}
	initial := fixture.copy(t, "initial", false)
	require(t, p.trimWriterCache(t.Context()))
	if len(p.writerCache.seals) != 2 || len(p.archive.recent) != 2 {
		t.Fatalf("expected two cached loose seals, got %d cached and %d loose", len(p.writerCache.seals), len(p.archive.recent))
	}
	cached := slices.Clone(p.writerCache.seals)
	inputs := slices.Clone(p.archive.recent)
	beforeAccess := cached[0].access.Load()
	want := retirementReplies(t, p.Reader())
	if cached[0].access.Load() <= beforeAccess {
		t.Fatal("the writable query did not access a cached seal")
	}

	dir := filepath.Join(p.archive.dir, promSequence("archive", 4))
	view, committed, err := p.buildCachedArchive(t.Context(), dir, inputs)
	require(t, err)
	if !committed {
		t.Fatal("did not build compact archive from the cached seals")
	}
	blocks := inputs[0].view.BlockCount() + inputs[1].view.BlockCount()
	require(t, p.Reader().InstallFloatArchive(view, blocks))
	p.noteCompactArchive(4)
	require(t, p.publishCompletedArchives(t.Context()))
	require(t, p.publishCompactCheckpoint(t.Context()))
	fixture.copy(t, "compacted", true)
	covered := retirementSourceKeys(source.snapshot(), fmt.Sprintf("%x", p.id), 4)
	if len(covered) == 0 {
		t.Fatal("no loose keys to reclaim")
	}
	oldRoot := "prom-query-catalog-v1/" + compactTestPrefix + "/root/" + initial.Root
	if _, exists := source.snapshot()[oldRoot]; !exists {
		t.Fatal("test needs a superseded root to reclaim")
	}
	for range 64 {
		require(t, p.reclaimRemoteProofs(t.Context()))
		fixture.advance(reclaimTestGrace)
		current := source.snapshot()
		if _, exists := current[oldRoot]; !exists && strings.Contains(string(current[compactLooseRegistry].data), `"LooseComplete":4`) {
			break
		}
	}
	if _, exists := source.snapshot()[oldRoot]; exists || p.journalLease.CheckpointFrontier().RetainedBeforeMS != 0 {
		t.Fatalf("superseded root did not drain independently of generation expiry: %s", source.snapshot()[compactLooseRegistry].data)
	}
	for key := range source.snapshot() {
		if covered[key] != "" {
			t.Fatalf("cached seal kept remote object %q alive", key)
		}
	}
	// The seal manifests and native files are still present because the
	// cache worker was stopped. Neither the query nor the merge may use them.
	if got := retirementReplies(t, p.Reader()); !slices.Equal(got, want) {
		t.Fatal("reclaimed loose objects changed query statuses or wire bytes")
	}
	if _, committed, err := p.buildCachedArchive(t.Context(), filepath.Join(p.archive.dir, "stale"), inputs); committed || !errors.Is(err, prompart.ErrS3CatalogCoverage) {
		t.Fatalf("the merge accepted retired cache entries: committed=%t err=%v", committed, err)
	}
	require(t, p.trimWriterCache(t.Context()))
	if len(p.writerCache.seals) != 0 || p.writerCache.bytes != 0 {
		t.Fatalf("reclaimed seals charged %d bytes in %d entries", p.writerCache.bytes, len(p.writerCache.seals))
	}
	for _, seal := range cached {
		payload, err := promWriterSealBytes(seal.file.path)
		require(t, err)
		if payload != 0 {
			t.Fatalf("covered seal %d retains %d payload bytes", seal.file.sequence, payload)
		}
	}
	require(t, p.Close())
	if !reopen {
		return
	}

	cfg.reclaim = nil
	cfg.RequireManagedCompact = true
	p = openJournalTestStore(t, cfg)
	if got := retirementReplies(t, p.Reader()); !slices.Equal(got, want) {
		t.Fatal("configured managed reopen changed query statuses or wire bytes")
	}
	require(t, p.Close())
}
