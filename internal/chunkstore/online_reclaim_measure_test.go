package chunkstore

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

// Opt-in fixed-work local qualification; never puts a multi-million-name
// benchmark into the ordinary/race test suite. Its fixture is auto-removed.
func TestOnlineReclaimMeasure(t *testing.T) {
	if os.Getenv("ORPHAN_RECLAIM_MEASURE") != "1" {
		t.Skip("set ORPHAN_RECLAIM_MEASURE=1")
	}
	ctx := context.Background()
	now := time.Unix(100000, 0)
	s, _ := openTestStore(t, t.TempDir(), Options{fs: vfs.Default, ExactBlocks: true, CacheSize: 32 << 20, MemTableSize: 8 << 20, SyncInterval: time.Second, Now: func() time.Time { return now }})
	defer closeTestStore(t, s)
	for i := 0; i < 32; i++ {
		createTestMetric(t, s, fmt.Sprintf("writer.%d", i))
	}
	const liveIDs = 2_000_000
	const orphanFrom = 1_000_001
	const orphanEnd = 1_100_001
	const high = 2_100_000
	began := time.Now()
	b := s.db.NewBatch()
	defer func() { _ = b.Close() }()
	flush := func() {
		if err := b.Commit(pebble.Sync); err != nil {
			t.Fatal(err)
		}
		b.Reset()
	}
	base, err := s.encodeCatalog(Metadata{MetricConfig: MetricConfig{Name: "bulk", Retentions: []Retention{{Step: 60, Count: 256}}, AggregationMethod: Average}, ID: 1, Generation: 1, Revision: 1})
	if err != nil {
		t.Fatal(err)
	}
	for id := uint64(33); id <= high; id++ {
		if id >= orphanFrom && id < orphanEnd {
			continue
		}
		binary.LittleEndian.PutUint64(base[1:], id)
		if err = b.Set(catalogKey(fmt.Sprintf("bulk.%08d", id)), base, nil); err != nil {
			t.Fatal(err)
		}
		// Two per-ID history key spaces for every live catalog ID, so
		// compaction encounters live neighbors rather than an empty catalog shell.
		payload := make([]byte, 64)
		for j := range payload {
			payload[j] = byte((id*6364136223846793005 + uint64(j)*1442695040888963407) >> uint(j%8*8))
		}
		for _, prefix := range [][]byte{[]byte("u"), {'t', 0, 0, 0, 0, 'u'}} {
			key := binary.BigEndian.AppendUint64(prefix, id)
			if err = b.Set(key, payload, nil); err != nil {
				t.Fatal(err)
			}
		}
		if id%10000 == 0 {
			flush()
		}
	}
	random := uint64(123)
	data := make([]byte, 1024)
	for id := uint64(orphanFrom); id < orphanEnd; id++ {
		for i := range data {
			random ^= random << 13
			random ^= random >> 7
			random ^= random << 17
			data[i] = byte(random)
		}
		for _, prefix := range [][]byte{[]byte("u"), {'t', 0, 0, 0, 0, 'u'}} {
			key := binary.BigEndian.AppendUint64(prefix, id)
			if err = b.Set(key, data, nil); err != nil {
				t.Fatal(err)
			}
		}
		if id%1000 == 0 {
			flush()
		}
	}
	if err = b.Set(sequenceKey(), uint64Bytes(high), nil); err != nil {
		t.Fatal(err)
	}
	flush()
	if err = s.db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err = s.db.Compact([]byte("a"), []byte("z"), true); err != nil {
		t.Fatal(err)
	}
	seedSeconds := time.Since(began).Seconds()
	traffic := func(during func()) (float64, uint64, time.Duration) {
		var wg sync.WaitGroup
		done := make(chan struct{})
		wg.Add(1)
		var samples []int64
		var writeErr error
		stalls := s.Stats().WriteStallNanos
		go func() {
			defer wg.Done()
			for n := 0; ; n++ {
				select {
				case <-done:
					return
				default:
				}
				start := time.Now()
				e := s.UpdateMany(ctx, fmt.Sprintf("writer.%d", n%32), []Point{{Timestamp: 99900 + int64(n%90), Value: math.Float64frombits(0x3ff0000000000000 + uint64(n))}})
				samples = append(samples, time.Since(start).Nanoseconds())
				if e != nil {
					writeErr = e
					return
				}
				time.Sleep(100 * time.Microsecond)
			}
		}()
		var once sync.Once
		stopTraffic := func() { once.Do(func() { close(done); wg.Wait() }) }
		defer stopTraffic()
		during()
		stopTraffic()
		if writeErr != nil {
			t.Fatal(writeErr)
		}
		if len(samples) == 0 {
			t.Fatal("no writes")
		}
		sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
		return float64(samples[len(samples)*99/100]) / 1e6, uint64(len(samples)), time.Duration(s.Stats().WriteStallNanos - stalls)
	}
	baselineP99, baselineWrites, baselineStalls := traffic(func() { time.Sleep(2 * time.Second) })
	before := s.Stats().DiskBytes
	var st OnlineReclaimStatus
	var scanSeconds, sweepSeconds float64
	sweepP99, sweepWrites, sweepStalls := traffic(func() {
		start := time.Now()
		st, err = s.StartOnlineReclaim(ctx, OnlineReclaimOptions{UnreferencedOptions: UnreferencedOptions{From: 1, Below: high, MinRunIDs: 64, Apply: true}, MaxIDs: 65536, MaxBytes: 16 << 20, BytesPerSecond: 32 << 20, L0Threshold: 12})
		scanSeconds = time.Since(start).Seconds()
		if err != nil {
			t.Fatal(err)
		}
		start = time.Now()
		for n := 0; st.State != "done" && n < 10000; n++ {
			st, err = s.OnlineReclaimStep(ctx, false)
			if err != nil {
				t.Fatal(err)
			}
			if st.State == "paused" {
				time.Sleep(10 * time.Millisecond)
			}
		}
		sweepSeconds = time.Since(start).Seconds()
		if st.State != "done" {
			t.Fatal("unfinished sweep")
		}
	})
	after := s.Stats().DiskBytes
	result := map[string]any{"live_ids": liveIDs, "orphan_ids": orphanEnd - orphanFrom, "orphan_logical_bytes": 2 * (orphanEnd - orphanFrom) * 1024, "seed_seconds": seedSeconds, "catalog_scan_seconds": scanSeconds, "sweep_seconds": sweepSeconds, "orphan_ids_per_second": float64(orphanEnd-orphanFrom) / sweepSeconds, "estimated_bytes_per_second": float64(st.EstimatedBytes) / sweepSeconds, "physical_bytes_per_second": float64(before-after) / sweepSeconds, "disk_before": before, "disk_after": after, "estimated_bytes": st.EstimatedBytes, "baseline_write_p99_ms": baselineP99, "sweep_write_p99_ms": sweepP99, "extra_write_p99_ms": sweepP99 - baselineP99, "baseline_writes": baselineWrites, "sweep_writes": sweepWrites, "baseline_stalls_seconds": baselineStalls.Seconds(), "sweep_stalls_seconds": sweepStalls.Seconds(), "ranges_deleted": st.RangesDeleted}
	out, _ := json.Marshal(result)
	t.Logf("MEASURE %s", out)
	if path := os.Getenv("ORPHAN_RECLAIM_MEASURE_OUT"); path != "" {
		if err = os.WriteFile(path, append(out, '\n'), 0600); err != nil {
			t.Fatal(err)
		}
	}
}
