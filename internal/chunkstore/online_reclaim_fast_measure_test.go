package chunkstore

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

// Opt-in disk-backed qualification. A raw Pebble fixture uses the Store's real
// reference scanner and maintenance steps; foreground latency is synced Set
// and live-key Get. The separate concurrent render oracle tests the codec/API.
func TestOnlineReclaimFastMeasure(t *testing.T) {
	measureOnlineReclaimFast(t, "new", (*Store).OnlineReclaimStep)
}

func measureOnlineReclaimFast(t *testing.T, mode string, step func(*Store, context.Context, bool) (OnlineReclaimStatus, error)) {
	t.Helper()
	if os.Getenv("RECLAIM_FAST_MEASURE") != "1" {
		t.Skip("set RECLAIM_FAST_MEASURE=1 (2GiB fixture)")
	}
	dir := t.TempDir()
	checkFree := func() {
		var st syscall.Statfs_t
		if err := syscall.Statfs(dir, &st); err != nil {
			t.Fatal(err)
		}
		if uint64(st.Bavail)*uint64(st.Bsize) < 40<<30 {
			t.Fatal("free disk below 40GiB; stopping")
		}
	}
	checkFree()
	var deleteFiles atomic.Int64
	opts := (&pebble.Options{Comparer: storeComparer, FS: vfs.Default, MemTableSize: 16 << 20, LBaseMaxBytes: 16 << 20,
		MaxConcurrentCompactions: func() int { return 2 }, EventListener: &pebble.EventListener{CompactionEnd: func(info pebble.CompactionInfo) {
			if info.Err == nil && info.Reason == "delete-only" {
				for _, level := range info.Input {
					deleteFiles.Add(int64(len(level.Tables)))
				}
			}
		}}}).EnsureDefaults()
	opts.Levels = make([]pebble.LevelOptions, 7)
	for i := range opts.Levels {
		opts.Levels[i].TargetFileSize = 32 << 20
		opts.Levels[i].Compression = pebble.NoCompression
	}
	cache := pebble.NewCache(32 << 20)
	defer cache.Unref()
	opts.Cache = cache
	db, err := pebble.Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := &Store{db: db}
	s.initReadContexts()
	defer s.readCancel()
	const group = uint64(131072)
	const orphan = uint64(98304)
	const high = 8*group + 1
	prefixes := [][]byte{[]byte("u"), {'t', 0, 0, 0, 0, 'u'}}
	key := func(prefix []byte, id uint64) []byte { return binary.BigEndian.AppendUint64(bytes.Clone(prefix), id) }
	// Fixed incompressible payload, identical for both modes and checked on reads.
	data := make([]byte, 1024)
	random := uint64(123)
	for i := range data {
		random ^= random << 13
		random ^= random >> 7
		random ^= random << 17
		data[i] = byte(random)
	}
	batch := db.NewBatch()
	defer batch.Close()
	commit := func() {
		if e := batch.Commit(pebble.NoSync); e != nil {
			t.Fatal(e)
		}
		batch.Reset()
	}
	began := time.Now()
	for _, prefix := range prefixes {
		for id := uint64(1); id < high; id++ {
			if err = batch.Set(key(prefix, id), data, nil); err != nil {
				t.Fatal(err)
			}
			if id%8192 == 0 {
				commit()
				if id%group == 0 {
					checkFree()
				}
			}
		}
		commit()
	}
	// Compact binary catalogs for the live quarter of each interleaved group.
	catalog := make([]byte, 37)
	catalog[0] = 1
	binary.LittleEndian.PutUint64(catalog[9:], 1)
	binary.LittleEndian.PutUint32(catalog[17:], uint32(Average))
	binary.LittleEndian.PutUint32(catalog[25:], 1)
	binary.LittleEndian.PutUint32(catalog[29:], 60)
	binary.LittleEndian.PutUint32(catalog[33:], 256)
	for id := uint64(1); id < high; id++ {
		if (id-1)%group < orphan {
			continue
		}
		binary.LittleEndian.PutUint64(catalog[1:], id)
		if err = batch.Set(catalogKey(fmt.Sprintf("live.%08d", id)), catalog, nil); err != nil {
			t.Fatal(err)
		}
		if id%8192 == 0 {
			commit()
		}
	}
	if err = batch.Set(sequenceKey(), uint64Bytes(high+1), nil); err != nil {
		t.Fatal(err)
	}
	commit()
	if err = db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err = db.Compact([]byte{0}, []byte{255}, false); err != nil {
		t.Fatal(err)
	}
	// Fresh live data above the bottom level ensures the starting LSM has more
	// than one populated level, and the reclaim runs with concurrent writes.
	for id := orphan + 1; id < orphan+4097; id++ {
		if err = batch.Set(key(prefixes[0], id), data, nil); err != nil {
			t.Fatal(err)
		}
	}
	commit()
	if err = db.Flush(); err != nil {
		t.Fatal(err)
	}
	// Do not attribute obsolete files from fixture construction to reclaim.
	seedDeadline := time.Now().Add(time.Minute)
	seedQuiet := time.Now()
	for {
		m := db.Metrics()
		if m.Table.ObsoleteCount != 0 || m.Table.ZombieCount != 0 || m.Compact.NumInProgress != 0 {
			seedQuiet = time.Now()
		}
		if time.Since(seedQuiet) >= 2*time.Second {
			break
		}
		if time.Now().After(seedDeadline) {
			t.Fatal("fixture did not settle")
		}
		time.Sleep(10 * time.Millisecond)
	}
	beforeMetrics := db.Metrics()
	levels := make([]int64, 7)
	populated := 0
	for i, l := range beforeMetrics.Levels {
		levels[i] = l.NumFiles
		if l.NumFiles > 0 {
			populated++
		}
	}
	if populated < 2 {
		t.Fatalf("fixture is not multi-level: %v", levels)
	}
	t.Logf("seed mode=%s seconds=%.3f levels=%v disk=%d", mode, time.Since(began).Seconds(), levels, beforeMetrics.DiskSpaceUsage())
	allocated := func() int64 {
		var total int64
		e := filepath.WalkDir(dir, func(path string, d os.DirEntry, e error) error {
			if os.IsNotExist(e) {
				return nil
			}
			if e != nil {
				return e
			}
			if d.IsDir() || !strings.HasSuffix(path, ".sst") {
				return nil
			}
			info, e := d.Info()
			if os.IsNotExist(e) {
				return nil
			}
			if e != nil {
				return e
			}
			total += info.Sys().(*syscall.Stat_t).Blocks * 512
			return nil
		})
		if e != nil {
			t.Fatal(e)
		}
		return total
	}
	beforeDisk := allocated()
	// Reject construction debris instead of counting it as reclaimed data.
	if beforeDisk > int64(high*2*1024)*11/10 {
		t.Fatalf("unsettled fixture: %d allocated bytes", beforeDisk)
	}
	compactBytes := func(m *pebble.Metrics) uint64 {
		var n uint64
		for _, l := range m.Levels {
			n += l.BytesCompacted
		}
		return n
	}
	beforeWritten := compactBytes(beforeMetrics)
	beforeDeleted := deleteFiles.Load()
	var writes, reads []int64
	var trafficErr error
	var wg sync.WaitGroup
	done := make(chan struct{})
	errs := make(chan error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		for n := uint64(0); ; n++ {
			select {
			case <-done:
				return
			default:
			}
			start := time.Now()
			e := db.Set([]byte(fmt.Sprintf("w/%02d", n%32)), data, pebble.Sync)
			writes = append(writes, time.Since(start).Nanoseconds())
			if e != nil {
				errs <- e
				return
			}
			time.Sleep(500 * time.Microsecond)
		}
	}()
	go func() {
		defer wg.Done()
		for n := uint64(0); ; n++ {
			select {
			case <-done:
				return
			default:
			}
			id := (n%8)*group + orphan + 1 + (n*7919)%(group-orphan)
			start := time.Now()
			v, c, e := db.Get(key(prefixes[n%2], id))
			if e == nil {
				if !bytes.Equal(v, data) {
					e = fmt.Errorf("live value changed at %d", id)
				}
				_ = c.Close()
			}
			reads = append(reads, time.Since(start).Nanoseconds())
			if e != nil {
				errs <- e
				return
			}
			time.Sleep(100 * time.Microsecond)
		}
	}()
	stopped := false
	stop := func() {
		if !stopped {
			close(done)
			wg.Wait()
			close(errs)
			stopped = true
			for e := range errs {
				trafficErr = e
			}
		}
	}
	defer stop()
	ctx := context.Background()
	opt := OnlineReclaimOptions{UnreferencedOptions: UnreferencedOptions{From: 1, Below: high, MinRunIDs: 64, Apply: true}, BytesPerSecond: 1 << 40, L0Threshold: 12}
	if mode == "old" {
		opt.MaxIDs = 65536
		opt.MaxBytes = 64 << 20
	}
	st, e := s.StartOnlineReclaim(ctx, opt)
	if e != nil {
		t.Fatal(e)
	}
	zero := uint64(0)
	st, e = s.SetOnlineReclaimRate(ctx, OnlineReclaimRateOptions{BytesPerSecond: &zero})
	if e != nil {
		t.Fatal(e)
	}
	began = time.Now()
	deadline := began.Add(10 * time.Minute)
	for st.State != "done" && time.Now().Before(deadline) {
		st, e = step(s, ctx, false)
		if e != nil {
			t.Fatal(e)
		}
		if st.State == "paused" {
			time.Sleep(10 * time.Millisecond)
		}
		checkFree()
	}
	if st.State != "done" {
		t.Fatal("reclaim timed out")
	}
	logicalSeconds := time.Since(began).Seconds()
	// Include asynchronous physical reclamation and a quiet period in wall time.
	quiet := time.Now()
	for time.Now().Before(deadline) {
		m := db.Metrics()
		if m.Compact.NumInProgress > 0 || m.Table.ObsoleteCount > 0 || m.Table.ZombieCount > 0 {
			quiet = time.Now()
		}
		if time.Since(quiet) >= 2*time.Second {
			break
		}
		time.Sleep(10 * time.Millisecond)
		checkFree()
	}
	seconds := time.Since(began).Seconds()
	stop()
	if trafficErr != nil {
		t.Fatal(trafficErr)
	}
	afterDisk := allocated()
	afterMetrics := db.Metrics()
	freed := beforeDisk - afterDisk
	if freed <= 0 {
		t.Fatal("no physical space freed")
	}
	p99 := func(values []int64) float64 {
		if len(values) == 0 {
			t.Fatal("no traffic samples")
		}
		sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
		return float64(values[len(values)*99/100]) / 1e6
	}
	// Exhaustive physical live-key oracle; all orphan keys must be invisible.
	var checked uint64
	for _, prefix := range prefixes {
		it, e := db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: prefixEnd(prefix)})
		if e != nil {
			t.Fatal(e)
		}
		for ok := it.First(); ok; ok = it.Next() {
			id := binary.BigEndian.Uint64(it.Key()[len(prefix):])
			if (id-1)%group < orphan || !bytes.Equal(it.Value(), data) {
				t.Fatalf("oracle id=%d", id)
			}
			checked++
		}
		if e = it.Error(); e != nil {
			t.Fatal(e)
		}
		_ = it.Close()
	}
	if checked != 2*8*(group-orphan) {
		t.Fatalf("missing live keys %d", checked)
	}
	result := map[string]any{"mode": mode, "seconds": seconds, "logical_seconds": logicalSeconds, "seconds_per_GiB": seconds / (float64(freed) / (1 << 30)), "compaction_bytes": compactBytes(afterMetrics) - beforeWritten, "write_amplification": float64(compactBytes(afterMetrics)-beforeWritten) / float64(freed), "delete_only_files": deleteFiles.Load() - beforeDeleted, "delete_only_compactions": afterMetrics.Compact.DeleteOnlyCount - beforeMetrics.Compact.DeleteOnlyCount, "disk_before": beforeDisk, "disk_after": afterDisk, "freed_GiB": float64(freed) / (1 << 30), "orphan_GiB": float64(2*8*orphan*1024) / (1 << 30), "write_p99_ms": p99(writes), "read_p99_ms": p99(reads), "writes": len(writes), "reads": len(reads), "oracle_live_keys": checked, "levels": levels}
	out, _ := json.Marshal(result)
	t.Logf("RECLAIM_FAST %s", out)
	if root := os.Getenv("RECLAIM_FAST_OUT"); root != "" {
		if e = os.WriteFile(filepath.Join(root, mode+".json"), append(out, '\n'), 0600); e != nil {
			t.Fatal(e)
		}
	}
}

// Worst-case retained tombstone read cost: automatic compaction is disabled so
// every disjoint tombstone remains present throughout the after measurement.
func TestOnlineReclaimTombstoneReadMeasure(t *testing.T) {
	if os.Getenv("RECLAIM_FAST_MEASURE") != "1" {
		t.Skip("set RECLAIM_FAST_MEASURE=1")
	}
	opts := (&pebble.Options{DisableAutomaticCompactions: true, Cache: pebble.NewCache(8 << 20)}).EnsureDefaults()
	defer opts.Cache.Unref()
	db, err := pebble.Open(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const tombstones = 8192
	key := func(id int) []byte { return []byte(fmt.Sprintf("u%08d", id)) }
	data := bytes.Repeat([]byte("retained-value"), 32)
	for i := 0; i < tombstones*2; i++ {
		if err = db.Set(key(i), data, pebble.NoSync); err != nil {
			t.Fatal(err)
		}
	}
	if err = db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err = db.Compact([]byte("u"), []byte("v"), false); err != nil {
		t.Fatal(err)
	}
	sample := func() float64 {
		samples := make([]int64, 50000)
		for n := range samples {
			start := time.Now()
			v, c, e := db.Get(key(2 * ((n * 7919) % tombstones)))
			if e != nil {
				t.Fatal(e)
			}
			if !bytes.Equal(v, data) {
				t.Fatal("live read changed")
			}
			_ = c.Close()
			samples[n] = time.Since(start).Nanoseconds()
		}
		sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
		return float64(samples[len(samples)*99/100]) / 1e6
	}
	_ = sample()
	before := sample()
	for i := 0; i < tombstones; i++ {
		if err = db.DeleteRange(key(2*i+1), key(2*i+2), pebble.NoSync); err != nil {
			t.Fatal(err)
		}
	}
	memtable := sample()
	if err = db.Flush(); err != nil {
		t.Fatal(err)
	}
	flushed := sample()
	t.Logf("TOMBSTONE_READ tombstones=%d samples=50000 before_p99_ms=%.6f memtable_p99_ms=%.6f flushed_p99_ms=%.6f oracle=identical", tombstones, before, memtable, flushed)
}
