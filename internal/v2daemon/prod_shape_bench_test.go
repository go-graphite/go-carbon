package v2daemon

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"syscall"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/internal/v2read"
	"github.com/go-graphite/go-carbon/points"
)

// BenchmarkProdShapeWrite drives receiver admission, L0, reader publication,
// seals and the normal size-tiered part merger. Event time advances without
// pacing: a synchronous barrier replaces each 10-second wall-clock seal.
// Use -benchtime=1x. V2_PROD_SHAPE_PROFILE names an optional output directory.
func BenchmarkProdShapeWrite(b *testing.B) {
	b.Run("prod", func(b *testing.B) { benchmarkProdShapeWrite(b, 1_616_000, false) })
	b.Run("dense", func(b *testing.B) { benchmarkProdShapeWrite(b, 30_000_000, false) })
}

func BenchmarkYoungPartCensus(b *testing.B) {
	if os.Getenv("V2_YOUNG_PART_CENSUS") == "" {
		b.Skip("set V2_YOUNG_PART_CENSUS=1 and -benchtime=1x for the paced replay")
	}
	benchmarkProdShapeWrite(b, 1_616_000, true)
}

func benchmarkProdShapeWrite(b *testing.B, pointsPerMinute int, paced bool) {
	const (
		nameCount      = 1_000_000
		sealsPerMinute = 6
		warmSeals      = 6
		measuredSeals  = 36
		owners         = 8
		packetSize     = 512
	)
	names := make([]string, nameCount)
	for i := range names {
		names[i] = fmt.Sprintf("bench.prod.region-%02d.cluster-%03d.host-%06d.requests.ten_secondly", i%23, i%311, i)
	}
	resolve := func(name string) ([]byte, error) {
		return v2core.EncodeRollupPolicy(v2core.RollupPolicy{
			Name: v2part.ID(name), Group: "bench",
			Config: sealrollup.Config{Method: sealrollup.Average, XFilesFactor: .5,
				Archives: []sealrollup.Archive{{Step: 10, Count: 17280}, {Step: 60, Count: 20160}, {Step: 1800, Count: 35040}}},
		})
	}
	oldIDKeys := v2part.IDKeys.Swap(true)
	b.Cleanup(func() { v2part.IDKeys.Store(oldIDKeys) })

	r, err := v2read.New(owners, 256<<20, 16<<20)
	if err != nil {
		b.Fatal(err)
	}
	r.Identities = &v2core.PolicyCatalog{}
	root := b.TempDir()
	l0Root := os.Getenv("V2_PROD_SHAPE_L0_TMPDIR")
	var l0Dir string
	if l0Root != "" {
		scratch, err := os.MkdirTemp(l0Root, "l0-")
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() {
			if err := os.RemoveAll(scratch); err != nil {
				b.Error(err)
			}
		})
		l0Dir = filepath.Join(scratch, "runs")
	}
	ledger := newProdShapeLedger()
	startClock := time.Now().Truncate(24 * time.Hour).Add(6 * time.Hour).Unix()
	sealInterval := time.Hour
	partWritten := ledger.partWritten
	var census *youngPartCensus
	if paced {
		if b.N != 1 {
			b.Fatal("paced replay requires -benchtime=1x")
		}
		sealInterval = 10 * time.Second
		census = newYoungPartCensus(startClock+warmSeals*10, 20)
		partWritten = func(path string, d v2part.Descriptor, inputs []v2part.Descriptor) {
			census.observe(d, inputs)
			ledger.partWritten(path, d, inputs)
		}
	}
	s, err := Open(root, Config{
		Layer: 3, Producers: 1, Shards: owners, MaxPendingRows: 4096,
		GroupInterval: time.Hour, SealInterval: sealInterval, SealMaxRows: 2 << 20,
		L0Dir: l0Dir,
		Hooks: v2core.Hooks{Identities: r.Identities, IDKeys: true, PublishPending: r.PublishPending, PartWritten: partWritten},
	})
	if err != nil {
		r.Close()
		b.Fatal(err)
	}
	defer func() {
		r.Close()
		if err := s.Close(); err != nil {
			b.Error(err)
		}
	}()

	o := &applicationOwner{p: s.Producers[0], resolve: resolve, reject: func(name string, err error) {
		b.Fatalf("reject %q: %v", name, err)
	}}
	batchNames := make([]string, packetSize)
	batchPoints := make([]points.Point, packetSize)
	startWall := time.Now()
	seal := func(tick int) {
		if paced {
			time.Sleep(time.Until(startWall.Add(time.Duration(tick) * sealInterval)))
		}
		clock := startClock + int64(tick)*10
		end := (tick + 1) * pointsPerMinute / sealsPerMinute
		for off := tick * pointsPerMinute / sealsPerMinute; off < end; off += packetSize {
			n := min(packetSize, end-off)
			for j := range n {
				// The sparse shape repeats the permutation every 37 seconds.
				// Dense seals make five passes, two event seconds apart.
				i := off + j
				name := int(int64(i%nameCount) * 707129 % nameCount)
				batchNames[j] = names[name]
				pass := (i - tick*pointsPerMinute/sealsPerMinute) / nameCount
				batchPoints[j] = points.Point{Timestamp: clock + int64(2*pass), Value: float64((name+13*tick+17*pass)%997) / 4}
			}
			if err := o.Append(batchNames[:n], nil, batchPoints[:n], nil, clock); err != nil {
				b.Fatal(err)
			}
		}
		if err := o.Flush(); err != nil {
			b.Fatal(err)
		}
	}
	for tick := range warmSeals {
		seal(tick)
	}
	if got := o.names.Len(); got != nameCount {
		b.Fatalf("admitted %d names, want %d", got, nameCount)
	}

	profileDir := os.Getenv("V2_PROD_SHAPE_PROFILE")
	if profileDir != "" {
		writeProdShapeHeap(b, filepath.Join(profileDir, "warm.heap"))
		f, err := os.Create(filepath.Join(profileDir, "write.cpu"))
		if err != nil {
			b.Fatal(err)
		}
		defer f.Close()
		if err := pprof.StartCPUProfile(f); err != nil {
			b.Fatal(err)
		}
		defer pprof.StopCPUProfile()
	}
	b.ReportAllocs()
	before := s.Core.Observe()
	beforeParts := ledger.snapshot(b)
	beforeFiles := prodShapeMetadataFiles(b, root)
	beforeIO := prodShapeIO(b)
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	cpuStart := prodShapeCPU(b)
	b.ResetTimer()
	for tick := warmSeals; tick < warmSeals+b.N*measuredSeals; tick++ {
		seal(tick)
	}

	// 42 event-time seals allow two 16-part background merges per owner.
	// Wait for them so a faster producer cannot undercount merger CPU.
	deadline := time.Now().Add(time.Minute)
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	var merges, mergeBytes, liveParts uint64
	for {
		merges, mergeBytes, liveParts = 0, 0, 0
		for _, stat := range s.Core.PartGCStats() {
			if stat.Error != "" {
				b.Fatal(stat.Error)
			}
			merges += stat.MergeRuns
			mergeBytes += stat.MergeReadBytes
			liveParts += stat.LiveParts
		}
		if merges >= 2*owners {
			break
		}
		if time.Now().After(deadline) {
			b.Fatalf("completed %d background merges, want at least %d", merges, 2*owners)
		}
		<-ticker.C
	}
	b.StopTimer()
	cpu := prodShapeCPU(b) - cpuStart
	afterIO := prodShapeIO(b)
	runtime.ReadMemStats(&m1)
	if profileDir != "" {
		pprof.StopCPUProfile()
		writeProdShapeHeap(b, filepath.Join(profileDir, "write.heap"))
	}
	after := s.Core.Observe()
	n := uint64(b.N * measuredSeals * pointsPerMinute / sealsPerMinute)
	if got := after.CommittedPoints - before.CommittedPoints; got != n {
		b.Fatalf("committed %d measured points, want %d", got, n)
	}
	b.ReportMetric(cpu*1e6/float64(n), "CPU-s/1M-points")
	b.ReportMetric(float64(m1.Mallocs-m0.Mallocs)/float64(n), "allocs/point")
	b.ReportMetric(float64(m1.TotalAlloc-m0.TotalAlloc)/float64(n), "B/point")
	b.ReportMetric(float64(n)/float64(b.N), "points/op")
	b.ReportMetric(float64(after.DurableSeals-before.DurableSeals)/float64(b.N), "seals/op")
	b.ReportMetric(float64(merges)/float64(b.N), "merges/op")
	b.ReportMetric(float64(mergeBytes)/float64(n), "merge-read-B/point")
	b.ReportMetric(float64(liveParts), "live-parts")
	b.ReportMetric(float64(after.SealNames-before.SealNames)/float64(n), "seal-names/point")
	ledger.report(b, n, beforeParts, beforeFiles, prodShapeMetadataFiles(b, root), before, after, beforeIO, afterIO)
	if paced {
		census.report(b)
	}
}

func prodShapeCPU(b *testing.B) float64 {
	b.Helper()
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		b.Fatal(err)
	}
	return float64(usage.Utime.Nano()+usage.Stime.Nano()) / 1e9
}

func writeProdShapeHeap(b *testing.B, path string) {
	b.Helper()
	f, err := os.Create(path)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	runtime.GC()
	if err := pprof.WriteHeapProfile(f); err != nil {
		b.Fatal(err)
	}
}
