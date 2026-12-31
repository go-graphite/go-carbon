package chunkstore_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/go-graphite/go-carbon/buckyd"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/whisperio"
)

// Exercise the real continuation codec and render path, with a second store
// receiving exactly the same ordered writes, creations and deletions.
func TestOnlineReclaimConcurrentBitIdentical(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	now := time.Unix(100000, 0)
	opts := func() store.Options {
		return store.Options{ExactBlocks: true, Continuation: &whisperio.ContinuationCodec{}, TimeBuckets: true, Now: func() time.Time { return now }, CacheSize: 4 << 20, MemTableSize: 1 << 20, SyncInterval: time.Hour}
	}
	open := func(dir string) *store.Store {
		s, e := store.Open(dir, opts().WithFS(store.NoSyncFSForTest{FS: vfs.Default}))
		if e != nil {
			t.Fatal(e)
		}
		return s
	}
	s := open(dir)
	control, e := store.Open("/control", opts().WithFS(vfs.NewMem()))
	if e != nil {
		t.Fatal(e)
	}
	defer control.Close()
	config := func(name string) store.MetricConfig {
		return store.MetricConfig{Name: name, Retentions: []store.Retention{{Step: 1, Count: 3600}}, AggregationMethod: store.Average}
	}
	var names []string
	var orphanIDs []uint64
	// Keep live IDs on both sides of 8 MiB of physical orphan values.
	// The hole still crosses the initial 32-ID and resumed 16-ID step limits.
	const liveEdge, orphans = 16, 128
	const metrics = 2*liveEdge + orphans
	for i := range metrics {
		name := fmt.Sprintf("seed.%03d", i)
		m, e := s.Create(ctx, config(name))
		if e != nil {
			t.Fatal(e)
		}
		if i >= liveEdge && i < liveEdge+orphans {
			orphanIDs = append(orphanIDs, m.ID)
			continue
		}
		names = append(names, name)
		if _, e = control.Create(ctx, config(name)); e != nil {
			t.Fatal(e)
		}
		points := []store.Point{{Timestamp: 99900, Value: math.Float64frombits(0x8000000000000000)}, {Timestamp: 99901, Value: math.Float64frombits(0x3ff0000000000001)}}
		for _, db := range []*store.Store{s, control} {
			if e = db.UpdateMany(ctx, name, points); e != nil {
				t.Fatal(e)
			}
		}
	}
	if e := s.SeedOnlineOrphansForTest(orphanIDs); e != nil {
		t.Fatal(e)
	}
	defer func() {
		if s != nil {
			_ = s.Close()
		}
	}()
	// Measure the actual store files. Pebble's estimated disk usage can
	// wrap while accounting for in-flight compaction and obsolete tables.
	diskBytes := func() int64 {
		var total int64
		err := filepath.WalkDir(dir, func(_ string, entry fs.DirEntry, err error) error {
			if errors.Is(err, fs.ErrNotExist) {
				return nil // Obsolete file removed since the directory read.
			}
			if err != nil {
				return err
			}
			if !entry.Type().IsRegular() {
				return nil
			}
			info, err := entry.Info()
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			if err != nil {
				return err
			}
			total += info.Size()
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return total
	}
	before := diskBytes()
	opt := store.OnlineReclaimOptions{UnreferencedOptions: store.UnreferencedOptions{From: 1, Below: metrics, MinRunIDs: 4, Apply: true}, MaxIDs: 32, MaxBytes: 4 << 20, BytesPerSecond: 1 << 40, L0Threshold: 100}
	st, e := s.StartOnlineReclaim(ctx, opt)
	if e != nil {
		t.Fatal(e)
	}
	// One committed step, then a real store close/open: live bitmap is lost,
	// while options, fence, space and next ID must survive.
	st, e = s.OnlineReclaimStep(ctx, false)
	if e != nil {
		t.Fatal(e)
	}
	zero, maxIDs, maxBytes, l0 := uint64(0), uint64(16), uint64(8<<20), int64(90)
	st, e = s.SetOnlineReclaimRate(ctx, store.OnlineReclaimRateOptions{BytesPerSecond: &zero, MaxIDs: &maxIDs, MaxBytes: &maxBytes, L0Threshold: &l0})
	if e != nil {
		t.Fatal(e)
	}
	cursor := st.NextID
	space := st.Space
	if e = s.Close(); e != nil {
		t.Fatal(e)
	}
	s = open(dir)
	restored, e := s.OnlineReclaimStatus()
	if e != nil || restored.NextID != cursor || restored.Space != space || restored.Options != st.Options {
		t.Fatalf("resume cursor: %+v %v", restored, e)
	}
	service, err := buckyd.New(buckyd.Config{TmpDir: t.TempDir()}, s)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(service.Handler())
	defer server.Close()
	stepHTTP := func() (store.OnlineReclaimStatus, error) {
		var status store.OnlineReclaimStatus
		resp, err := http.Post(server.URL+"/v1/maintenance/reclaim-orphans", "application/json", bytes.NewBufferString(`{"Action":"step"}`))
		if err != nil {
			return status, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return status, fmt.Errorf("online HTTP %d", resp.StatusCode)
		}
		err = json.NewDecoder(resp.Body).Decode(&status)
		return status, err
	}
	// Spread bounded traffic across the resumed sweep. Each wave runs
	// alongside a request and finishes before the next request can advance.
	const trafficSteps, operationsPerStep = 5, 20
	update := func(first int) error {
		for n := first; n < first+operationsPerStep; n++ {
			name := names[n%len(names)]
			points := []store.Point{{Timestamp: 99902 + int64(n%90), Value: math.Float64frombits(0x3ff0000000000000 + uint64(n))}}
			for _, db := range []*store.Store{s, control} {
				if err := db.UpdateMany(ctx, name, points); err != nil {
					return err
				}
			}
			if n%10 == 0 {
				name = fmt.Sprintf("new.%d", n)
				for _, db := range []*store.Store{s, control} {
					if _, err := db.Create(ctx, config(name)); err != nil {
						return err
					}
					if err := db.UpdateMany(ctx, name, points); err != nil {
						return err
					}
				}
				if n%20 == 0 {
					for _, db := range []*store.Store{s, control} {
						if err := db.Delete(ctx, name); err != nil {
							return err
						}
					}
				}
			}
		}
		return nil
	}
	read := func(first int) error {
		for n := first; n < first+operationsPerStep; n++ {
			if _, err := s.Fetch(ctx, names[n%len(names)], 99800, 100000); err != nil {
				return err
			}
		}
		return nil
	}
	trafficCompleted := 0
	for steps := 0; st.State != "done" && steps < 1000; steps++ {
		var wg sync.WaitGroup
		var writeErr, readErr error
		if steps < trafficSteps {
			first := steps * operationsPerStep
			wg.Go(func() { writeErr = update(first) })
			wg.Go(func() { readErr = read(first) })
			trafficCompleted += operationsPerStep
		}
		st, e = stepHTTP()
		wg.Wait()
		if err := errors.Join(writeErr, readErr); err != nil {
			t.Fatal(err)
		}
		if e != nil {
			break
		}
	}
	if e != nil || st.State != "done" {
		t.Fatalf("sweep: %+v %v", st, e)
	}
	if st.Options.BytesPerSecond != 0 {
		t.Fatal("oracle was paced")
	}
	if trafficCompleted != trafficSteps*operationsPerStep {
		t.Fatalf("incomplete concurrent traffic: %d writes and reads", trafficCompleted)
	}
	// Include every surviving new name, not just the original live names.
	listed, e := control.List(ctx, "")
	if e != nil {
		t.Fatal(e)
	}
	for _, m := range listed {
		a, err := s.Fetch(ctx, m.Name, 99800, 100000)
		if err != nil {
			t.Fatal(err)
		}
		b, err := control.Fetch(ctx, m.Name, 99800, 100000)
		if err != nil {
			t.Fatal(err)
		}
		if len(a.Values) != len(b.Values) {
			t.Fatalf("%s lengths", m.Name)
		}
		for i := range a.Values {
			if math.Float64bits(a.Values[i]) != math.Float64bits(b.Values[i]) {
				t.Fatalf("%s point %d differs", m.Name, i)
			}
		}
	}
	// Let obsolete-table removal finish; net disk includes concurrent live writes.
	deadline := time.Now().Add(time.Second)
	after := diskBytes()
	for after >= before/2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
		after = diskBytes()
	}
	if after >= before/2 {
		t.Fatalf("space not returned: %d -> %d", before, after)
	}
	// A fresh dry run counts residual orphan spans after all compactions.
	opt.Apply = false
	if _, e = s.StartOnlineReclaim(ctx, opt); e != nil {
		t.Fatal(e)
	}
	for steps := 0; steps < 1000; steps++ {
		st, e = s.OnlineReclaimStep(ctx, false)
		if e != nil {
			t.Fatal(e)
		}
		if st.State == "done" {
			break
		}
	}
	if st.EstimatedBytes != 0 {
		t.Fatalf("orphan bytes remain: %+v", st)
	}
	t.Logf("BIT_IDENTICAL names=%d writes=%d renders=%d disk_before=%d disk_after=%d space_back=%.2f%%", len(listed), trafficCompleted, trafficCompleted, before, after, 100*(1-float64(after)/float64(before)))
}
