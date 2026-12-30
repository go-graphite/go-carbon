package v2daemon

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"runtime/pprof"
	"slices"
	"strconv"
	"sync"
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
	b.Run("prod", func(b *testing.B) { benchmarkProdShapeWrite(b, 1_616_000, false, false) })
	b.Run("dense", func(b *testing.B) { benchmarkProdShapeWrite(b, 30_000_000, false, false) })
}

// BenchmarkYoungTierRuntime waits for three 16-seal cohorts per owner and
// measures renders from a further seal outside the write accounting window.
func BenchmarkYoungTierRuntime(b *testing.B) {
	benchmarkProdShapeWrite(b, 1_616_000, false, true)
}

func BenchmarkYoungPartCensus(b *testing.B) {
	if os.Getenv("V2_YOUNG_PART_CENSUS") == "" {
		b.Skip("set V2_YOUNG_PART_CENSUS=1 and -benchtime=1x for the paced replay")
	}
	benchmarkProdShapeWrite(b, 1_616_000, true, false)
}

func benchmarkProdShapeWrite(b *testing.B, pointsPerMinute int, paced, youngTrial bool) {
	const (
		nameCount      = 1_000_000
		sealsPerMinute = 6
		warmSeals      = 6
		owners         = 8
		packetSize     = 512
	)
	measuredSeals, mergeCohorts := 36, 2
	var quota uint64
	if youngTrial {
		if b.N != 1 {
			b.Fatal("young tier replay requires -benchtime=1x")
		}
		measuredSeals, mergeCohorts = 48, 3
		var err error
		quota, err = strconv.ParseUint(os.Getenv("V2_PROD_SHAPE_YOUNG_BYTES"), 10, 64)
		if err != nil {
			b.Fatal("set V2_PROD_SHAPE_YOUNG_BYTES to the arm's byte quota")
		}
	}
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
	var stage func(string)
	if youngTrial {
		unlabelled := context.Background()
		sealCPU := pprof.WithLabels(unlabelled, pprof.Labels("write-phase", "seal"))
		mergeCPU := pprof.WithLabels(unlabelled, pprof.Labels("write-phase", "merge"))
		stage = func(name string) {
			switch name {
			case "seal":
				pprof.SetGoroutineLabels(sealCPU)
			case "merge-start":
				pprof.SetGoroutineLabels(mergeCPU)
			case "seal-finished", "merge-finished":
				pprof.SetGoroutineLabels(unlabelled)
			}
		}
	}
	s, err := Open(root, Config{
		Layer: 3, Producers: 1, Shards: owners, MaxPendingRows: 4096,
		GroupInterval: time.Hour, SealInterval: sealInterval, SealMaxRows: 2 << 20,
		L0Dir: l0Dir, YoungPartBytes: quota,
		Hooks: v2core.Hooks{Identities: r.Identities, IDKeys: true, PublishPending: r.PublishPending, PartWritten: partWritten, Stage: stage},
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
	var peak prodShapeYoungPeak
	var stopPeak func()
	if youngTrial {
		peakStop, peakDone := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(peakDone)
			peak.sample(root, l0Dir, peakStop)
		}()
		stopPeak = sync.OnceFunc(func() {
			close(peakStop)
			<-peakDone
		})
		defer stopPeak()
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

	// Wait for the complete 16-seal cohorts so faster intake cannot
	// undercount merger CPU.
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
		if merges >= uint64(mergeCohorts*owners) {
			break
		}
		if time.Now().After(deadline) {
			b.Fatalf("completed %d background merges, want at least %d", merges, mergeCohorts*owners)
		}
		<-ticker.C
	}
	b.StopTimer()
	cpu := prodShapeCPU(b) - cpuStart
	if youngTrial {
		stopPeak()
		if peak.err != nil {
			b.Fatal(peak.err)
		}
	}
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
	if youngTrial {
		b.ReportMetric(float64(peak.heap), "heap-peak-B")
		b.ReportMetric(float64(peak.l0), "l0-peak-B")
		b.ReportMetric(float64(after.YoungPartBytesHighWater), "young-peak-B")
		if quota != 0 && after.YoungPartBytesHighWater == 0 {
			b.Fatal("young arm did not retain any parts")
		}
		// Give both readers the same fresh, sealed cohort after CPU and
		// write accounting finish. The candidate reads its packed parts.
		tick := warmSeals + measuredSeals
		seal(tick)
		prodShapeRenderSamples(b, r, names, tick, pointsPerMinute, startClock)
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

type prodShapeYoungPeak struct {
	heap, l0 uint64
	err      error
}

func (p *prodShapeYoungPeak) sample(root, l0Dir string, stop <-chan struct{}) {
	pattern := filepath.Join(root, "*", "core", "owner-*", "l0", "l0-*[0-9]")
	if l0Dir != "" {
		pattern = filepath.Join(l0Dir, "owner-*", "l0-*[0-9]")
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	heap := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	for {
		metrics.Read(heap)
		p.heap = max(p.heap, heap[0].Value.Uint64())
		files, err := filepath.Glob(pattern)
		if err != nil {
			p.err = err
			return
		}
		var bytes uint64
		for _, path := range files {
			info, err := os.Stat(path)
			if errors.Is(err, os.ErrNotExist) {
				continue // a merge reclaimed the prefix during sampling
			}
			if err != nil {
				p.err = err
				return
			}
			bytes += uint64(info.Size())
		}
		p.l0 = max(p.l0, bytes)
		select {
		case <-stop:
			return
		case <-ticker.C:
		}
	}
}

func prodShapeRenderSamples(b *testing.B, reader *v2read.Reader, names []string, tick, pointsPerMinute int, startClock int64) {
	b.Helper()
	clock := startClock + int64(tick)*10
	first := tick * pointsPerMinute / 6
	cohort := (tick+1)*pointsPerMinute/6 - first
	samples := make([]time.Duration, 512)
	for j := range samples {
		i := first + j*cohort/len(samples)
		name := int(int64(i%len(names)) * 707129 % int64(len(names)))
		want := float64((name+13*tick)%997) / 4
		matched := false
		begin := time.Now()
		err := reader.FetchMany(context.Background(), names[name:name+1], clock-10, clock+10, clock+10, func(_ string, series *v2read.Series) error {
			if series != nil {
				for at, value := range series.Values {
					if series.From+int64(at)*series.Step == clock && value == want {
						matched = true
					}
				}
			}
			return nil
		})
		samples[j] = time.Since(begin)
		if err != nil || !matched {
			b.Fatalf("render of fresh point %s at %d: want %g, found %t, %v", names[name], clock, want, matched, err)
		}
	}
	slices.Sort(samples)
	b.ReportMetric(float64(samples[len(samples)/2].Nanoseconds())/1e3, "render-p50-us")
	b.ReportMetric(float64(samples[(len(samples)*99+99)/100-1].Nanoseconds())/1e3, "render-p99-us")
}
