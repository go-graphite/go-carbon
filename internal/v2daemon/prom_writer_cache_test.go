package v2daemon

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
)

func TestPrometheusWriterSealCacheLRU(t *testing.T) {
	older, newer := new(atomic.Int64), new(atomic.Int64)
	older.Store(1)
	newer.Store(2)
	cache := promWriterCache{seals: []promCachedSeal{{access: older}, {access: newer}}}
	if got := cache.oldestSeal(); got != 0 {
		t.Fatalf("oldest admission = %d, want 0", got)
	}
	older.Store(3)
	if got := cache.oldestSeal(); got != 1 {
		t.Fatalf("oldest after a read = %d, want 1", got)
	}
}

// spec: A 1-byte writer seal cache retains 0 bytes of an oversized remotely durable seal and only the latest checkpoint.
func TestPerfPrometheusWriterSealCacheRecovery(t *testing.T) {
	_, cfg := checkpointStoreTest(t, true)
	cfg.RetireJournal = true
	cfg.IntakeCheckpointIncrementalWrites = true
	cfg.WriterSealCacheBytes = 1
	cfg.Reader = prompart.ReaderOptions{BlocksCacheBytes: 1 << 20, PostingsCacheBytes: 1 << 20}
	p := openJournalTestStore(t, cfg)
	for ts := int64(1); ts <= 2; ts++ {
		if err := appendJournalTestPoint(t, p, ts, uint64(ts)); err != nil {
			t.Fatal(err)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		dir := filepath.Join(p.parts, promSequence("seal", uint64(ts)))
		if bytes, err := promWriterSealBytes(dir); err != nil || bytes != 0 {
			t.Fatalf("oversized seal left %d payload bytes: %v", bytes, err)
		}
		if _, err := os.Stat(filepath.Join(p.checkpointDir(uint64(ts)), promCheckpointName)); err != nil {
			t.Fatalf("newest checkpoint missing: %v", err)
		}
		p = openJournalTestStore(t, cfg)
	}
	if _, err := os.Stat(p.checkpointDir(1)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("older checkpoint remains: %v", err)
	}
	journalTestSamples(t, p, 1, 2)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}

	// Compare directly against the same immutable data restored locally with
	// the budget disabled, using distinct directories and successive leases.
	request := prom.SelectRequest{Tenant: "one", Start: 0, End: 10,
		Matchers: []prom.Matcher{{Name: "__name__", Value: "metric", Type: "="}}}
	var answers [2][]byte
	for i, budget := range []int64{0, 1} {
		cfg.Path = t.TempDir()
		cfg.WriterSealCacheBytes = budget
		p := openJournalTestStore(t, cfg)
		rows, err := p.Reader().Select(t.Context(), request)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != 1 || len(rows[0].Samples) != 2 {
			t.Fatalf("budget %d returned %+v", budget, rows)
		}
		answers[i], err = json.Marshal(rows)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if string(answers[0]) != string(answers[1]) {
		t.Fatalf("remote fallback changed response bytes: %s vs %s", answers[0], answers[1])
	}
}

func TestPrometheusWriterSealCacheReadsEvictedLiveSeal(t *testing.T) {
	t.Parallel()
	objects, cfg := checkpointStoreTest(t)
	cfg.SealMaxRows = 1
	cfg.blockPublishInterval = time.Millisecond
	cfg.RetireJournal = true
	cfg.WriterSealCacheBytes = 1
	p := openJournalTestStore(t, cfg)
	if err := appendJournalTestPoint(t, p, 1, 0x8000000000000000); err != nil {
		t.Fatal(err)
	}
	waitArchiveTestFile(t, filepath.Join(p.parts, promSequence("seal", 1), "remote"))
	objects.mu.Lock()
	before := len(objects.gets)
	objects.mu.Unlock()

	journalTestSamples(t, p, 0x8000000000000000)
	objects.mu.Lock()
	gets := slices.Clone(objects.gets[before:])
	objects.mu.Unlock()
	if !slices.ContainsFunc(gets, func(key string) bool { return strings.Contains(key, "/data/") }) {
		t.Fatalf("evicted live seal did not read remote data: %v", gets)
	}
}
