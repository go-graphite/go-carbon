package whisperio

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
)

// BenchmarkClassicUpdateGroupReads follows the persister's indexed batch path.
// The imported classic metrics have settled history plus six overlapping
// flushes of newer groups. Four updates share a commit, with or without a
// warmed metadata cache.
func BenchmarkClassicUpdateGroupReads(b *testing.B) {
	const metrics, batch, points = 256, 4, 240
	ctx := context.Background()
	m, seed, base := tailClassicSeed(b, store.Average, .5)
	root := b.TempDir()
	now := base
	template := filepath.Join(root, "seed")
	options := store.Options{
		ExactBlocks: true, TimeBuckets: true, Continuation: &ContinuationCodec{keepClassicGroupGets: true},
		Now: func() time.Time { return time.Unix(now+1, 0) }, SyncInterval: time.Hour,
		CacheSize: 64 << 20, MemTableSize: 4 << 20, BloomFilterBits: 10,
		L0CompactionThreshold: 16, L0StopWritesThreshold: 32, LBaseMaxBytes: 64 << 20, TargetFileSize: 256 << 10,
	}
	db, err := store.Open(template, options)
	if err != nil {
		b.Fatal(err)
	}
	names := make([]string, metrics)
	image := classicTransfer(seed, store.Snapshot{Metadata: m})
	for i := range names {
		names[i] = fmt.Sprintf("bench.classic.%04d", i)
		image.Config.Name, image.Version.Name = names[i], names[i]
		if _, err := db.ImportTransfer(ctx, []store.TransferMetric{image}); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Compact(); err != nil {
		b.Fatal(err)
	}
	input := make([]store.MetricUpdate, batch)
	for i := range input {
		input[i].Points = make([]store.Point, points)
	}
	update := func(b *testing.B, active *store.Store, tick int, clock *int64) {
		b.Helper()
		if tick%(metrics/batch) == 0 {
			*clock += points * 6
		}
		for i := range input {
			input[i].Name = names[(batch*tick+i)%metrics]
			for j := range input[i].Points {
				stamp := *clock - int64(points-j)*6
				if j < 8 && i%2 == 0 {
					stamp -= 12 * 3600 // restored backlog and repeated minute slots
				}
				input[i].Points[j] = store.Point{Timestamp: stamp, Value: float64((tick + j) % 97)}
			}
		}
		if err := active.UpdateBatch(ctx, input, nil); err != nil {
			b.Fatal(err)
		}
	}
	for round := range 6 {
		for i := range metrics / batch {
			update(b, db, round*(metrics/batch)+i, &now)
		}
		if err := db.Flush(); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}

	for _, warm := range []bool{false, true} {
		for _, gets := range []bool{true, false} {
			b.Run(fmt.Sprintf("warm=%v/fresh=%v", warm, gets), func(b *testing.B) {
				dir := filepath.Join(b.TempDir(), "sample")
				if err := os.CopyFS(dir, os.DirFS(template)); err != nil {
					b.Fatal(err)
				}
				clock := now
				opts := options
				opts.Now = func() time.Time { return time.Unix(clock+1, 0) }
				opts.Continuation = &ContinuationCodec{keepClassicGroupGets: gets}
				if warm {
					opts.MetadataCacheSize = 64 << 20
				}
				db, err := store.Open(dir, opts)
				if err != nil {
					b.Fatal(err)
				}
				defer func() {
					if err := db.Close(); err != nil {
						b.Error(err)
					}
				}()
				// Prime the cache and start timing with a fresh memtable. The
				// warmed path carries cached group bytes across this flush.
				for i := range metrics / batch {
					update(b, db, i, &clock)
				}
				if err := db.Flush(); err != nil {
					b.Fatal(err)
				}
				count := store.CountContinuationGetsForTest()
				before := db.Stats()
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					update(b, db, i, &clock)
				}
				b.StopTimer()
				n := float64(b.N * batch)
				after := db.Stats()
				b.ReportMetric(float64(count())/n, "gets/metric")
				b.ReportMetric(float64(after.TableCacheHits+after.TableCacheMisses-before.TableCacheHits-before.TableCacheMisses)/n, "tables/metric")
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/n, "ns/metric")
			})
		}
	}
}
