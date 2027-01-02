package cache

import (
	"bytes"
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/go-graphite/go-carbon/points"
)

// spec: With 1 captured point for a name refused by creation quota, shutdown writes 0 records for that name to the WAL.
func TestPerfCapturedQuotaSkipsWAL(t *testing.T) {
	core := New()
	defer core.Stop()
	const denied = "perf.capture.denied"
	core.SetCreationThrottle(func(batch *points.Points, _ bool) bool { return batch.Metric == denied })
	writes := 0
	core.DivertToPointWriter(func(batch *points.Points) error {
		writes++
		if batch.Metric == denied {
			t.Errorf("over-quota metric %q reached the WAL", batch.Metric)
		}
		return nil
	})
	var stream RecoveryStream
	source := stream.NextCaptured()
	core.AddCapturedFrom(points.OnePoint(denied, 1, 1), source)
	core.AddCapturedFrom(points.OnePoint("perf.capture.allowed", 1, 1), source)
	if stats := core.AdmissionStats(); writes != 1 || stats.Throttled != 1 {
		t.Fatalf("captured WAL writes=%d, rejected points=%d", writes, stats.Throttled)
	}
}

// spec: A diverted shutdown WAL writes a 64-point record in 1 write with 0 heap allocations after warmup.
func TestPerfBinaryShutdownWAL(t *testing.T) {
	core := New()
	defer core.Stop()
	record := points.OnePoint("perf.wal", 1, 1)
	for index := 2; index <= 64; index++ {
		record.Add(float64(index), int64(index))
	}
	var observed bytes.Buffer
	var writes int
	core.DivertToBinaryXlog(perfDumpWriter(func(raw []byte) (int, error) {
		writes++
		return observed.Write(raw)
	}))
	core.Add(record)
	if writes != 1 {
		t.Fatalf("shutdown WAL made %d writes, want 1", writes)
	}
	var count int
	if err := points.ReadBinary(&observed, func(decoded *points.Points) { count += len(decoded.Data) }); err != nil || count != 64 {
		t.Fatalf("shutdown WAL decoded %d points: %v", count, err)
	}
	core.DivertToBinaryXlog(io.Discard)
	if allocations := testing.AllocsPerRun(100, func() { core.Add(record) }); allocations != 0 {
		t.Fatalf("warm shutdown WAL allocated %g times", allocations)
	}
}

func TestBinaryXlogConcurrentRecords(t *testing.T) {
	c := New()
	var out bytes.Buffer
	c.DivertToBinaryXlog(&out)
	var wg sync.WaitGroup
	for worker := 0; worker < 16; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for n := 0; n < 1000; n++ {
				c.Add(points.OnePoint(fmt.Sprintf("worker.%d", worker), float64(n), int64(n)).Add(-float64(n), int64(n+1000)))
			}
		}(worker)
	}
	wg.Wait()
	seen := map[string]int{}
	if err := points.ReadBinary(&out, func(p *points.Points) {
		n := seen[p.Metric]
		if len(p.Data) != 2 || p.Data[0].Timestamp != int64(n) || p.Data[0].Value != float64(n) || p.Data[1].Value != -float64(n) {
			t.Fatalf("interleaved or reordered record: %+v", p)
		}
		seen[p.Metric]++
	}); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 16 {
		t.Fatalf("lost writers: %v", seen)
	}
	for _, count := range seen {
		if count != 1000 {
			t.Fatal(count)
		}
	}
	if !c.IsEmpty() {
		t.Fatal("diverted points entered the cache")
	}
}
