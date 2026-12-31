package carbonserver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/points"
	"go.uber.org/zap"
)

func TestMappedCatalogRebuildParity(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	db, err := store.Open(filepath.Join(root, "store"), store.Options{SyncInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	l, _ := newScanTestListener(root, filepath.Join(root, "live.flc"), 2)
	l.logger = zap.NewNop()
	l.SetMetricStore(db)
	l.SetQuotaUsageReportFrequency(time.Minute)
	l.SetQuotas([]*Quota{{Pattern: "a", Metrics: 1}, {Pattern: "a0", Metrics: 10_000}})
	l.internalStatsDir = root

	random := rand.New(rand.NewSource(42))
	namespaces := []string{"a", "a0", "a-sibling", "空间", "z"}
	var names []string
	catalog := make(map[string]store.Metadata)
	add := func(name string) {
		t.Helper()
		m, err := db.Create(ctx, store.MetricConfig{
			Name: name, Retentions: []store.Retention{{Step: 1, Count: 1 + random.Intn(240)}},
			AggregationMethod: store.Average,
		})
		if err != nil {
			t.Fatal(err)
		}
		catalog[name] = m
	}
	remove := func(name string) {
		t.Helper()
		if err := db.Delete(ctx, name); err != nil {
			t.Fatal(err)
		}
		delete(catalog, name)
	}
	for _, name := range []string{"a", "a.keep", "a0.keep", "空间.值"} {
		add(name)
	}
	for i := range 256 {
		name := fmt.Sprintf("%s.n%d.m%d", namespaces[random.Intn(len(namespaces))], random.Intn(8), i)
		add(name)
		names = append(names, name)
	}

	for epoch := range 4 {
		var deleted, renamed []string
		if epoch != 0 {
			for i := range 24 {
				slot := random.Intn(len(names))
				old := names[slot]
				remove(old)
				deleted = append(deleted, old)
				name := fmt.Sprintf("%s.n%d.add%d_%d", namespaces[random.Intn(len(namespaces))], random.Intn(8), epoch, i)
				if i%2 == 0 {
					name = old + ".renamed"
					renamed = append(renamed, name)
				}
				add(name)
				names[slot] = name
			}
		}
		t.Run(fmt.Sprint(epoch), func(t *testing.T) {
			old := l.CurrentFileIndex()
			if err := l.RefreshMetricStoreIndex(); err != nil {
				t.Fatal(err)
			}
			got := l.CurrentFileIndex()
			if old != nil {
				defer old.trieIdx.snapshot.close()
			}
			if got == old || got.trieIdx.snapshot.manifest.Records != uint64(len(catalog)) || len(got.details) != len(catalog) {
				t.Fatal("expected a full rebuild containing every catalog metric and its details")
			}
			for _, name := range deleted {
				if l.MetricExists(name) {
					t.Fatalf("deleted name %q still indexed", name)
				}
			}
			for _, name := range renamed {
				if _, exists := catalog[name]; exists && !l.MetricExists(name) {
					t.Fatalf("renamed metric %q missing", name)
				}
			}

			referenceCache := filepath.Join(root, "reference.flc")
			reference := buildMappedCatalogReference(t, referenceCache, l.storageFilesystemPath(), catalog)
			defer reference.close()
			snapshot := got.trieIdx.snapshot
			if snapshot.manifest.Index.SHA256 != reference.manifest.Index.SHA256 ||
				snapshot.manifest.Metadata.SHA256 != reference.manifest.Metadata.SHA256 {
				t.Fatal("snapshot FST or metadata bytes differ from the serial writer")
			}
			read := func(path string) []byte {
				t.Helper()
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				return data
			}
			cache := read(l.fileListCache)
			if !bytes.Equal(cache, read(referenceCache)) {
				t.Fatal("compressed file-list cache differs from the serial writer")
			}
			t.Logf("snapshot records=%d fst=%x metadata=%x cache=%x", snapshot.manifest.Records,
				snapshot.manifest.Index.SHA256, snapshot.manifest.Metadata.SHA256, sha256.Sum256(cache))
			want := newTrie(".wsp", 0, l.estimateSize)
			want.snapshot = reference
			if err := l.applySharedStoreQuotas(want); err != nil {
				t.Fatal(err)
			}
			for _, pattern := range []string{"*", "a/*", "a0/*", "{a,a-sibling}/*/*", "空间/*", "missing/*"} {
				paths, leaves, _, _, err := got.trieIdx.query(pattern, 1024, nil)
				expected, expectedLeaves, _, _, expectedErr := want.query(pattern, 1024, nil)
				if err != nil || expectedErr != nil || !reflect.DeepEqual(paths, expected) || !reflect.DeepEqual(leaves, expectedLeaves) {
					t.Fatalf("find %q differs: %v %v, want %v %v", pattern, paths, err, expected, expectedErr)
				}
			}
			for name, metadata := range catalog {
				logical, _ := metricStoreLogicalSize(metadata)
				if detail := got.details[name]; detail == nil || detail.Size != logical {
					t.Fatalf("wrong size details for %q: %+v", name, detail)
				}
			}
			if len(got.trieIdx.quotaNodes) != len(want.quotaNodes) {
				t.Fatal("quota node count differs")
			}
			for name, node := range want.quotaNodes {
				if gotNode := got.trieIdx.quotaNodes[name]; gotNode == nil || *gotNode.usage != *node.usage {
					t.Fatalf("quota usage for %q differs: %v, want %v", name, gotNode, node.usage)
				}
			}
			for name, rejected := range map[string]bool{"a.keep": false, "a.new": true, "a0.new": false} {
				point := points.OnePoint(name, 1, 1)
				dirs, isNew := want.metricDirs(point)
				if decision := l.ShouldThrottleCreation(point, false); decision != rejected || decision != (isNew && want.throttleUsage(point, dirs)) {
					t.Fatalf("quota decision for %q = %v, want %v", name, decision, rejected)
				}
			}
		})
	}
	if current := l.CurrentFileIndex(); current != nil {
		defer current.trieIdx.snapshot.close()
	}
}

func buildMappedCatalogReference(t *testing.T, path, root string, catalog map[string]store.Metadata) *indexSnapshot {
	t.Helper()
	names := make([]string, 0, len(catalog))
	for name := range catalog {
		names = append(names, name)
	}
	key := func(name string) string { return strings.ReplaceAll(metricStoreVirtualPath(name), "/", "\x00") }
	sort.Slice(names, func(i, j int) bool { return key(names[i]) < key(names[j]) })
	cache, err := NewFileListCache(path, FLCVersion2, 'w')
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Abort()
	writer, err := newIndexSnapshotWriter(path, root)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.abort()
	for _, name := range names {
		logical, points := metricStoreLogicalSize(catalog[name])
		entry := FLCEntry{Path: metricStoreVirtualPath(name), LogicalSize: logical, DataPoints: points}
		if err := cache.Write(&entry); err != nil {
			t.Fatal(err)
		}
		if err := writer.append(&entry); err != nil {
			t.Fatal(err)
		}
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	if err := writer.finish(); err != nil {
		t.Fatal(err)
	}
	snapshot, err := openIndexSnapshot(path, root)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

// Seed with TestMetricStoreHeapScale in seed mode using its client-series shape.
func BenchmarkMappedCatalogRebuild(b *testing.B) {
	directory := os.Getenv("CATALOG_REBUILD_BENCH_DIR")
	if directory == "" {
		b.Skip("set CATALOG_REBUILD_BENCH_DIR to a seeded store with at least 2M metrics")
	}
	root := filepath.Join(directory, "originals")
	db, err := store.Open(filepath.Join(directory, "store"), store.Options{
		ExactBlocks: true, ReadOnly: true, IncrementalSource: root, CacheSize: 64 << 20,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	count, err := db.CatalogHighWatermark(context.Background())
	if err != nil || count < 2_000_000 {
		b.Fatalf("need at least 2M catalog metrics, have %d: %v", count, err)
	}

	l, _ := newScanTestListener(root, filepath.Join(b.TempDir(), "files.flc"), 2)
	l.logger = zap.NewNop()
	l.SetMetricStore(db)
	l.SetEstimateSize(nil)
	b.ReportAllocs()
	var before, after syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &before); err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		previous := l.CurrentFileIndex()
		l.metricStoreCursor = 0
		if err := l.RefreshMetricStoreIndex(); err != nil {
			b.Fatal(err)
		}
		if previous != nil {
			_ = previous.trieIdx.snapshot.close()
		}
	}
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &after); err != nil {
		b.Fatal(err)
	}
	cpu := func(r syscall.Rusage) time.Duration { return time.Duration(r.Utime.Nano() + r.Stime.Nano()) }
	b.ReportMetric(float64(cpu(after)-cpu(before))/float64(b.N), "cpu-ns/op")
	snapshot := l.CurrentFileIndex().trieIdx.snapshot
	defer snapshot.close()
	if snapshot.manifest.Records != count {
		b.Fatalf("built %d rows, want %d", snapshot.manifest.Records, count)
	}
}
