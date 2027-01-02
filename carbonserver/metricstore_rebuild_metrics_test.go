package carbonserver

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	prom "github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

func TestMetricStoreRebuildMetricsExcludeIncrementalUpdates(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"trie", "mapped", "trigram"} {
		t.Run(mode, func(t *testing.T) {
			db := openMemoryMetricStore(t, store.Options{SyncInterval: time.Hour})
			l := NewCarbonserverListener(nil)
			l.logger = zap.NewNop()
			l.SetWhisperData(t.TempDir())
			l.SetTrieIndex(mode != "trigram")
			l.SetTrigramIndex(mode == "trigram")
			l.SetMetricStore(db)
			if mode == "mapped" {
				l.SetFileListCache(filepath.Join(t.TempDir(), "files.gz"))
				l.SetFileListCacheVersion(2)
				l.SetIncrementalIndexScratch(t.TempDir())
			}
			defer l.Stop()
			registry := prom.NewRegistry()
			l.InitPrometheus(registry)
			check := func(want uint64) {
				t.Helper()
				families, err := registry.Gather()
				if err != nil {
					t.Fatal(err)
				}
				found := 0
				for _, family := range families {
					switch family.GetName() {
					case "metric_store_index_rebuilds_total":
						found++
						if got := family.Metric[0].GetCounter().GetValue(); got != float64(want) {
							t.Fatalf("rebuild attempts = %v, want %d", got, want)
						}
					case "metric_store_index_rebuild_duration_seconds":
						found++
						h := family.Metric[0].GetHistogram()
						if h.GetSampleCount() != want || want > 0 && h.GetSampleSum() <= 0 {
							t.Fatalf("rebuild durations = %v", h)
						}
					}
				}
				if found != 2 {
					t.Fatal("missing rebuild metrics")
				}
			}
			refresh := func() {
				t.Helper()
				if err := l.RefreshMetricStoreIndex(); err != nil {
					t.Fatal(err)
				}
			}
			check(0)
			refresh() // Initial full rebuild, including an empty catalog.
			check(1)
			refresh() // No changes: not a rebuild.
			check(1)
			ctx := context.Background()
			m, err := db.Create(ctx, store.MetricConfig{Name: "jobs.metric", Retentions: []store.Retention{{Step: 1, Count: 60}}, AggregationMethod: store.Average})
			if err != nil {
				t.Fatal(err)
			}
			refresh() // Tries can append; trigram must rebuild.
			want := uint64(1)
			if mode == "trigram" {
				want++
			}
			check(want)
			if outcomes, err := db.DeleteBatchIfUnchanged(ctx, []store.Metadata{m}); err != nil || outcomes[0] != nil {
				t.Fatalf("delete = %v, %v", outcomes, err)
			}
			refresh() // Deletion requires a full rebuild in every representation.
			check(want + 1)
		})
	}
}

// spec: Publishing a rebuilt mapped catalog waits 1 full scan interval before the next scheduled scan.
func TestPerfMappedCatalogRebuildResetsScanInterval(t *testing.T) {
	root := t.TempDir()
	db, err := store.Open(filepath.Join(root, "store"), store.Options{SyncInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	l, _ := newScanTestListener(root, filepath.Join(root, "files.flc"), 2)
	l.logger = zap.NewNop()
	l.SetMetricStore(db)
	l.scanTicker = time.NewTicker(time.Hour)
	defer l.Stop()

	const interval = 5 * time.Millisecond
	l.SetScanFrequency(interval)
	l.updateScheduledFileList(root, nil, nil)
	initial := l.CurrentFileIndex().trieIdx
	defer initial.snapshot.close()
	waitForScan := func() {
		t.Helper()
		select {
		case <-l.scanTicker.C:
		case <-time.After(time.Second):
			t.Fatal("expected the short periodic scan interval")
		}
	}
	waitForScan()

	l.SetScanFrequency(time.Hour)
	l.updateScheduledFileList(root, nil, nil) // Idle refresh leaves the schedule alone.
	waitForScan()
	ctx := context.Background()
	if _, err := db.Create(ctx, store.MetricConfig{
		Name: "a.metric", Retentions: []store.Retention{{Step: 1, Count: 60}}, AggregationMethod: store.Average,
	}); err != nil {
		t.Fatal(err)
	}
	l.updateScheduledFileList(root, nil, nil)
	if l.CurrentFileIndex().trieIdx != initial || !l.MetricExists("a.metric") {
		t.Fatal("expected an incremental addition")
	}
	waitForScan()

	if err := db.Delete(ctx, "a.metric"); err != nil {
		t.Fatal(err)
	}
	l.updateScheduledFileList(root, nil, nil)
	current := l.CurrentFileIndex().trieIdx
	if current == initial || l.MetricExists("a.metric") {
		t.Fatal("expected a full rebuild after deletion")
	}
	defer current.snapshot.close()
	select {
	case <-l.scanTicker.C:
		t.Fatal("periodic tick arrived before the new interval")
	case <-time.After(4 * interval):
	}
}
