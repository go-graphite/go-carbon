package chunkstore

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

// nativeBenchRange models one converted range: half the names carry 5.8 KB and
// half 146 KB of incompressible blocks, mostly in the shared history bucket
// with the newest blocks in one or two of a month of hourly buckets.
func nativeBenchRange(rng *rand.Rand, names, hours int) (ranges [][]RelayoutKV, size int64) {
	for i := range names {
		total := 5_800
		if i%2 == 1 {
			total = 146_000
		}
		var keys []RelayoutKV
		buckets := []uint32{uint32(1 + rng.IntN(hours)), uint32(1 + rng.IntN(hours))}
		slices.Sort(buckets)
		for g := 0; total > 0; g++ {
			n := min(total, 4096)
			total -= n
			bucket := uint32(0)
			if total == 0 {
				bucket = buckets[1]
			} else if total <= 4096 {
				bucket = buckets[0]
			}
			value := make([]byte, n)
			for j := 0; j < n; j += 8 {
				binary.LittleEndian.PutUint64(value[j:], rng.Uint64())
			}
			suffix := binary.BigEndian.AppendUint32([]byte("fc"), uint32(g))
			keys = append(keys, RelayoutKV{ContinuationBucketKey(bucket, suffix), value})
			size += int64(n + 32)
		}
		slices.SortFunc(keys, func(a, b RelayoutKV) int { return compareBytes(a.Key, b.Key) })
		ranges = append(ranges, keys)
	}
	return ranges, size
}

func compareBytes(a, b []byte) int {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return int(a[i]) - int(b[i])
		}
	}
	return len(a) - len(b)
}

// Imports four ranges into a store holding live data around the reserved IDs
// while a foreground stream commits one small write every 500 us. Reports
// target-side MB/s per import slot (table build plus ingest), ingest calls and
// tables per GB, and foreground commit latency during the import. Run with
// -benchtime=1x; the donor export and wire decoding are outside the timer.
func BenchmarkNativeTableIngest(b *testing.B) {
	const names, hours, rangesPerRun, liveIDs = 1024, 720, 4, 40_000
	for _, mode := range []struct {
		name   string
		limits nativeTableLimits
	}{{"legacy", legacyNativeTableLimits}, {"batched", defaultNativeTableLimits}} {
		b.Run(mode.name, func(b *testing.B) {
			for range b.N {
				b.StopTimer()
				s, err := Open(b.TempDir(), Options{fs: nativeTestDiskFS{vfs.Default}, ExactBlocks: true, TimeBuckets: true, CacheSize: 64 << 20, MemTableSize: 32 << 20})
				if err != nil {
					b.Fatal(err)
				}
				s.nativeLimits = mode.limits
				rng := rand.New(rand.NewPCG(7, 11))
				// Live names below and above the reserved IDs in the same buckets.
				value := make([]byte, 600)
				for start := 0; start < liveIDs; start += 1000 {
					batch := s.db.NewBatch()
					for id := start; id < start+1000; id++ {
						liveID := uint64(id)
						if id >= liveIDs/2 {
							liveID += 1 << 20
						}
						for _, bucket := range []uint32{0, uint32(1 + rng.IntN(hours)), uint32(1 + rng.IntN(hours))} {
							for j := 0; j < len(value); j += 8 {
								binary.LittleEndian.PutUint64(value[j:], rng.Uint64())
							}
							key := appendContinuationKey(nil, continuationPrefix(liveID, 1), ContinuationBucketKey(bucket, []byte("fc\x00\x00\x00\x00")))
							if err := batch.Set(key, value, nil); err != nil {
								b.Fatal(err)
							}
						}
					}
					if err := batch.Commit(pebble.NoSync); err != nil {
						b.Fatal(err)
					}
				}
				if err := s.db.Flush(); err != nil {
					b.Fatal(err)
				}
				if err := s.db.Compact([]byte{0}, []byte{0xff}, true); err != nil {
					b.Fatal(err)
				}
				fixtures := make([][][]RelayoutKV, rangesPerRun)
				var input int64
				for r := range fixtures {
					var size int64
					fixtures[r], size = nativeBenchRange(rng, names, hours)
					input += size
				}
				stop := make(chan struct{})
				var latencies []time.Duration
				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()
					fg := rand.New(rand.NewPCG(3, 5))
					v := make([]byte, 200)
					for {
						select {
						case <-stop:
							return
						default:
						}
						key := appendContinuationKey(nil, continuationPrefix(uint64(fg.IntN(liveIDs/2)), 1), ContinuationBucketKey(uint32(hours), binary.BigEndian.AppendUint32([]byte("fc"), fg.Uint32())))
						began := time.Now()
						if err := s.db.Set(key, v, pebble.NoSync); err != nil {
							panic(err)
						}
						latencies = append(latencies, time.Since(began))
						time.Sleep(500 * time.Microsecond)
					}
				}()
				var tables, sstBytes uint64
				began := time.Now()
				b.StartTimer()
				for r, fixture := range fixtures {
					first := uint64(liveIDs/2 + 1 + r*names)
					t, err := s.newNativeTables(fmt.Sprintf("%064x", r+1), first)
					if err != nil {
						b.Fatal(err)
					}
					for i, keys := range fixture {
						for _, kv := range keys {
							if err := t.add(context.Background(), Metadata{ID: first + uint64(i), Generation: 1, Continuation: true}, kv); err != nil {
								b.Fatal(err)
							}
						}
					}
					if err := t.close(); err != nil {
						b.Fatal(err)
					}
					receipts, _ := t.receipts()
					for _, receipt := range receipts {
						sstBytes += receipt.Bytes
					}
					tables += uint64(len(t.paths))
					if err := s.ingestNativeFiles(context.Background(), t.paths); err != nil {
						b.Fatal(err)
					}
					_ = s.fs.RemoveAll(t.directory)
				}
				b.StopTimer()
				elapsed := time.Since(began)
				close(stop)
				wg.Wait()
				slices.Sort(latencies)
				pct := func(p float64) float64 {
					if len(latencies) == 0 {
						return 0
					}
					return float64(latencies[min(len(latencies)-1, int(p*float64(len(latencies))))].Microseconds()) / 1000
				}
				calls := s.nativeCounters.ingestCalls.Load()
				gb := float64(sstBytes) / 1e9
				b.ReportMetric(float64(input)/1e6/elapsed.Seconds(), "MB/s/slot")
				b.ReportMetric(float64(calls)/gb, "calls/GB")
				b.ReportMetric(float64(tables)/gb, "tables/GB")
				b.ReportMetric(pct(0.50), "commit-p50-ms")
				b.ReportMetric(pct(0.99), "commit-p99-ms")
				b.ReportMetric(pct(1), "commit-max-ms")
				b.ReportMetric(float64(s.ingestStats.l0Bytes.Load())/1e6, "L0-MB")
				if err := s.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
