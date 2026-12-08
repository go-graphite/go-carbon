package whisperio

import (
	"context"
	"fmt"
	"io/fs"
	"math/rand"
	"path/filepath"
	"strings"
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
)

// BenchmarkNamedSumBatch measures the nsum-v1 scan read (one read view, shared
// iterators) on small continuation names: 1m:7d + 1h:1y holding one day of
// minute points and 29 days of hourly points, about 15-20 KB of SST per name.
func BenchmarkNamedSumBatch(b *testing.B) {
	const names = 500
	const now = 1_800_000_000
	dir := filepath.Join(b.TempDir(), "store")
	db, err := openTestStore(dir, store.Options{ExactBlocks: true, Continuation: &ContinuationCodec{}, Now: func() time.Time { return time.Unix(now, 0) }, CacheSize: 64 << 20, MemTableSize: 4 << 20})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	rng := rand.New(rand.NewSource(1))
	retentions := []store.Retention{{Step: 60, Count: 7 * 1440}, {Step: 3600, Count: 365 * 24}}
	list := make([]string, names)
	points := make([]store.Point, 0, 1440+29*24)
	for i := range list {
		// Distinct integer counters per name, so blocks do not compress
		// across names.
		points = points[:0]
		for ts := int64(now - 30*86400); ts < now-86400; ts += 3600 {
			points = append(points, store.Point{Timestamp: ts, Value: float64(rng.Intn(1 << 30))})
		}
		for ts := int64(now - 86400); ts < now; ts += 60 {
			points = append(points, store.Point{Timestamp: ts, Value: float64(rng.Intn(1 << 30))})
		}
		list[i] = fmt.Sprintf("bench.scan.host%05d.cpu.user", i)
		if _, err := db.Create(ctx, store.MetricConfig{Name: list[i], Retentions: retentions, AggregationMethod: store.Average}); err != nil {
			b.Fatal(err)
		}
		if err := db.UpdateMany(ctx, list[i], points); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		b.Fatal(err)
	}
	if err := db.Compact(); err != nil {
		b.Fatal(err)
	}
	var sst int64
	_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err == nil && strings.HasSuffix(path, ".sst") {
			if info, err := d.Info(); err == nil {
				sst += info.Size()
			}
		}
		return nil
	})
	b.Logf("%d names, %.1f KB SST per name", names, float64(sst)/names/1024)
	for _, window := range []struct {
		name        string
		from, until int
	}{{"day-1m", now - 86400, now - 60}, {"month-1h", now - 30*86400, now - 86400}} {
		b.Run(window.name, func(b *testing.B) {
			b.SetBytes(sst) // MB/s of stored name data scanned
			var points uint64
			for range b.N {
				points = 0
				if err := db.NamedSumBatch(ctx, list, window.from, window.until, 1, false, func(_ int, sum store.NamedSum) error {
					points += sum.Count
					return nil
				}); err != nil {
					b.Fatal(err)
				}
			}
			if points == 0 {
				b.Fatal("empty window")
			}
			b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N)/names, "us/name")
			b.ReportMetric(float64(points)/names, "points/name")
		})
	}
}
