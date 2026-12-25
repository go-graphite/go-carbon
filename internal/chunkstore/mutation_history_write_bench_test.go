package chunkstore_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/whisperio"
)

func BenchmarkMutationHistoryWrite(b *testing.B) {
	const epoch = 1_000_000
	for _, layout := range []string{"chunks", "continuation"} {
		for _, history := range []string{"absent", "present"} {
			b.Run(layout+"/"+history, func(b *testing.B) {
				ctx := b.Context()
				o := store.Options{
					ExactBlocks: true, CacheSize: 2 << 20, MemTableSize: 4 << 20,
					MetadataCacheSize: 8 << 20, SyncInterval: time.Hour,
					Now: func() time.Time { return time.Unix(epoch, 0) },
				}
				if layout == "continuation" {
					o.TimeBuckets = true
					o.Continuation = &whisperio.ContinuationCodec{ReuseBlockKeys: true, DirectLateWrites: true}
				}
				db, err := store.Open("/store", o.WithFS(vfs.NewMem()))
				if err != nil {
					b.Fatal(err)
				}
				defer func() {
					if err := db.Close(); err != nil {
						b.Error(err)
					}
				}()
				var names [256]string
				point := [1]store.Point{{Timestamp: epoch - 256, Value: 1}}
				for i := range names {
					names[i] = fmt.Sprintf("bench.metric.%04d", i)
					_, err := db.Create(ctx, store.MetricConfig{
						Name: names[i], Retentions: []store.Retention{{Step: 1, Count: 1024}},
						AggregationMethod: store.Average, XFilesFactor: 0.5,
					})
					if err != nil {
						b.Fatal(err)
					}
					if history == "present" {
						if _, _, err := db.MutationProof(ctx, names[i], epoch-1024, epoch+1); err != nil {
							b.Fatal(err)
						}
					}
				}
				if err := db.FlushForTest(); err != nil {
					b.Fatal(err)
				}
				// Warm committed misses and fill the bounded histories.
				for i := range 17 {
					point[0].Timestamp = epoch - 256 + int64(i)
					for _, name := range names {
						if err := db.UpdateMany(ctx, name, point[:]); err != nil {
							b.Fatal(err)
						}
					}
				}

				before := db.ProofStats()
				b.ReportAllocs()
				for i := 0; b.Loop(); i++ {
					point[0].Timestamp = epoch - 239 + int64(i/len(names)%239)
					point[0].Value = float64(i + 2)
					if err := db.UpdateMany(ctx, names[i%len(names)], point[:]); err != nil {
						b.Fatal(err)
					}
				}
				after := db.ProofStats()
				writes := after.UntrackedWrites - before.UntrackedWrites
				if history == "present" {
					writes = after.TrackedWrites - before.TrackedWrites
				}
				if writes != uint64(b.N) {
					b.Fatalf("expected %d %s-history writes, got %d", b.N, history, writes)
				}
			})
		}
	}
}
