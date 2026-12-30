package v2core

import (
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"runtime/pprof"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2dict"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

var youngPartHistory = sealrollup.Config{
	Method: sealrollup.Average, XFilesFactor: .5,
	Archives: []sealrollup.Archive{{Step: 10, Count: 17280}, {Step: 60, Count: 20160}, {Step: 1800, Count: 35040}},
}

const (
	youngNames  = 1_000_000
	youngOwners = 8
	youngEpoch  = 1_700_006_400
)

type youngReplayOwner struct {
	dir     string
	planner *coreRollups
	batches []Batch
	source  v2part.Provenance
	disk    []v2part.Descriptor
	ram     []youngPart
	sealed  uint64
}

func youngReplayCatalog(t testing.TB, root string) *PolicyCatalog {
	t.Helper()
	old := v2part.IDKeys.Swap(true)
	t.Cleanup(func() { v2part.IDKeys.Store(old) })
	dict, err := v2dict.Open(filepath.Join(root, "dict"), v2dict.Options{NoMerge: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := dict.Close(); err != nil {
			t.Error(err)
		}
	})
	catalog := &PolicyCatalog{}
	catalog.dict.Store(dict)
	return catalog
}

func youngReplayAdmit(t testing.TB, catalog *PolicyCatalog, name string, config sealrollup.Config) *PolicyIdentity {
	t.Helper()
	definition, err := EncodeRollupPolicy(RollupPolicy{
		Name: v2part.ID(name), Group: "bench", Config: config,
	})
	if err != nil {
		t.Fatal(err)
	}
	metric, err := catalog.admit(name, definition)
	if err != nil {
		t.Fatal(err)
	}
	return metric
}

func writeYoungInput(dir string, plan plannedRollupPart) (v2part.Descriptor, error) {
	path := filepath.Join(dir, "stage.sst")
	d, err := writePlannedRollupTuples(path, plan)
	if err != nil {
		return d, err
	}
	err = os.Rename(path, filepath.Join(dir, "parts", hex.EncodeToString(d.SHA256[:])+".sst"))
	return d, err
}

type youngHeldHeap struct {
	payload, index, overhead, slack uint64
}

func youngPartsHeap(owners []youngReplayOwner) (h youngHeldHeap) {
	definitions := make(map[*byte]bool)
	for _, owner := range owners {
		h.overhead += uint64(cap(owner.ram)) * uint64(unsafe.Sizeof(youngPart{}))
		for _, p := range owner.ram {
			h.payload += uint64(len(p.records))*uint64(unsafe.Sizeof(sealrollup.Record{})) +
				uint64(len(p.envelopes)+len(p.encoded))
			if p.packed != nil {
				h.overhead += uint64(unsafe.Sizeof(*p.packed))
				h.payload += uint64(len(p.packed.slab))
				h.slack += uint64(cap(p.packed.slab) - len(p.packed.slab))
			}
			h.index += uint64(len(p.metrics)) * uint64(unsafe.Sizeof(youngPartMetric{}))
			h.slack += uint64(cap(p.records)-len(p.records))*uint64(unsafe.Sizeof(sealrollup.Record{})) +
				uint64(cap(p.metrics)-len(p.metrics))*uint64(unsafe.Sizeof(youngPartMetric{})) +
				uint64(cap(p.envelopes)-len(p.envelopes)+cap(p.encoded)-len(p.encoded))
			d := p.descriptor
			h.overhead += uint64(cap(d.FirstKey)+cap(d.LastKey)+2*cap(d.VShards)) +
				uint64(cap(d.Coverage.Policies))*uint64(unsafe.Sizeof(v2part.ArchivePolicy{}))
			for _, policy := range d.Coverage.Policies {
				if base := unsafe.SliceData(policy.Definition); base != nil && !definitions[base] {
					definitions[base] = true
					h.overhead += uint64(cap(policy.Definition))
				}
			}
		}
	}
	return h
}

func youngSettledHeap() uint64 {
	// Two collections also drain sync.Pool's victim cache. Do this in a
	// separate retention-only run so it never changes the timed merge.
	runtime.GC()
	runtime.GC()
	return youngReplayHeap()
}

func youngReplayCPU(b *testing.B) float64 {
	b.Helper()
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		b.Fatal(err)
	}
	return float64(usage.Utime.Nano()+usage.Stime.Nano()) / 1e9
}

func youngReplayHeap() uint64 {
	s := [1]metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(s[:])
	return s[0].Value.Uint64()
}

// BenchmarkYoungPartReplay compares 8 independent first merges, one per owner.
// Each admits its share of a single common 1M-name, 1.616-point/minute input.
// The planner's real seals advance by ten event seconds. No foreground DB
// publication, L0, tier-2 merge, network, or render is timed.
func BenchmarkYoungPartReplay(b *testing.B) {
	arm := os.Getenv("V2_YOUNG_PART_ARM")
	if arm == "" {
		b.Skip("set V2_YOUNG_PART_ARM=A, B, C or D and -benchtime=1x")
	}
	if b.N != 1 || arm != "A" && arm != "B" && arm != "C" && arm != "D" {
		b.Fatal("young-part replay requires arm A, B, C or D and -benchtime=1x")
	}
	retain := retainYoungPart
	switch arm {
	case "C":
		retain = retainYoungEncoded
	case "D":
		retain = retainYoungPacked
	}
	fanin := 10
	if value := os.Getenv("V2_YOUNG_PART_FANIN"); value != "" {
		n, err := strconv.Atoi(value)
		if err != nil || n < 2 || n > sealedMergeFanIn {
			b.Fatalf("invalid fan-in %q", value)
		}
		fanin = n
	}
	parallelMerges := min(4, runtime.GOMAXPROCS(0)) // half the 8 scheduler CPUs
	root := b.TempDir()
	catalog := youngReplayCatalog(b, root)
	names := make([]*PolicyIdentity, youngNames)
	for i := range names {
		name := fmt.Sprintf("bench.prod.region-%02d.cluster-%03d.host-%06d.requests.ten_secondly", i%23, i%311, i)
		names[i] = youngReplayAdmit(b, catalog, name, youngPartHistory)
	}
	if err := catalog.partDict().Sync(); err != nil {
		b.Fatal(err)
	}
	var owners [youngOwners]youngReplayOwner
	for i := range owners {
		o := &owners[i]
		o.dir = filepath.Join(root, fmt.Sprintf("owner-%d", i))
		o.planner = newCoreRollups()
		o.planner.identities = catalog
		o.planner.parallelism = 1
		o.source = v2part.Provenance{Incarnation: v2part.PartID{1, byte(i)}, Stream: "replay"}
		if err := os.MkdirAll(filepath.Join(o.dir, "parts"), 0700); err != nil {
			b.Fatal(err)
		}
	}
	savedPartID := mergePartID
	mergePartID = func(id *v2part.PartID) error { *id = v2part.PartID{0xff}; return nil }
	b.Cleanup(func() { mergePartID = savedPartID })

	var failures [youngOwners]error
	runOwners := func(workers int, fn func(int, *youngReplayOwner) error) {
		var wg sync.WaitGroup
		for worker := range workers {
			wg.Go(func() {
				for i := worker; i < len(owners); i += workers {
					failures[i] = fn(i, &owners[i])
				}
			})
		}
		wg.Wait()
		for _, err := range failures {
			if err != nil {
				b.Fatal(err)
			}
		}
	}

	const pointsPerMinute = 1_616_000
	rows := make([]Row, (pointsPerMinute+5)/6)
	fill := func(tick int) int {
		for i := range owners {
			owners[i].batches = owners[i].batches[:0]
		}
		start, end := tick*pointsPerMinute/6, (tick+1)*pointsPerMinute/6
		clock := int64(youngEpoch + tick*10)
		for j := start; j < end; j++ {
			// Same cyclic permutation and values as the paced daemon census.
			n := int(int64(j%youngNames) * 707129 % youngNames)
			h := names[n]
			point := &rows[j-start]
			*point = Row{Time: clock, Bits: math.Float64bits(float64((n+13*tick)%997) / 4), Seq: 1}
			o := &owners[int(h.vshard)%len(owners)]
			o.batches = append(o.batches, Batch{
				ID: h.id, Registered: h, Clock: clock, Order: uint64(j + 1), Points: rows[j-start : j-start+1],
			})
		}
		return end - start
	}

	var plans [youngOwners]coreSealPlan
	planSeal := func(tick int) {
		runOwners(youngOwners, func(i int, o *youngReplayOwner) error {
			var err error
			plans[i], err = o.planner.planParts(coreSealInput{
				Batches: o.batches, Next: coreFrontier{NextPart: uint64(tick + 1)},
			})
			return err
		})
	}

	const warm = 6
	for tick := range warm {
		fill(tick)
		planSeal(tick)
		runOwners(youngOwners, func(i int, _ *youngReplayOwner) error {
			plans[i].Commit()
			return nil
		})
	}

	runtime.GC()
	baseHeap := youngReplayHeap()
	var peakHeap atomic.Uint64
	peakHeap.Store(baseHeap)
	stopSample := make(chan struct{})
	sampleDone := make(chan struct{})
	go func() {
		defer close(sampleDone)
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				peakHeap.Store(max(peakHeap.Load(), youngReplayHeap()))
			case <-stopSample:
				return
			}
		}
	}()
	defer func() {
		close(stopSample)
		<-sampleDone
	}()
	var planCPU, sealCPU, mergeCPU float64
	phase := func(name string, fn func()) float64 {
		before := youngReplayCPU(b)
		pprof.Do(context.Background(), pprof.Labels("young-replay", name), func(context.Context) { fn() })
		return youngReplayCPU(b) - before
	}

	totalPoints := 0
	b.ResetTimer()
	for tick := warm; tick < warm+fanin; tick++ {
		totalPoints += fill(tick)
		planCPU += phase("plan", func() { planSeal(tick) })
		sealCPU += phase("seal", func() {
			runOwners(youngOwners, func(i int, o *youngReplayOwner) (err error) {
				p := plans[i]
				defer func() {
					if err != nil {
						p.Abort()
					} else {
						p.Commit()
					}
				}()
				if len(p.Parts) != 1 {
					return fmt.Errorf("owner %d wrote %d scopes", i, len(p.Parts))
				}
				part := p.Parts[0]
				part.Spec.Scope.Part = v2part.PartID{byte(tick + 1), byte(i + 1)}
				part.Spec.Source.Stream = o.source.Stream
				part.Spec.Source.Incarnation = o.source.Incarnation
				part.Spec.Source.Seq = uint64(tick + 1)
				if arm != "A" {
					m, err := retain(part)
					if err != nil {
						return err
					}
					o.ram = append(o.ram, m)
				} else {
					d, err := writeYoungInput(o.dir, part)
					if err != nil {
						return err
					}
					o.disk = append(o.disk, d)
					o.sealed += d.Bytes
				}
				return nil
			})
		})
	}
	perPoint := float64(totalPoints)
	held := youngPartsHeap(owners[:])
	reportHeld := func() {
		b.ReportMetric(float64(held.payload)/perPoint, "held-payload-B/point")
		b.ReportMetric(float64(held.index)/perPoint, "held-index-B/point")
		b.ReportMetric(float64(held.overhead)/perPoint, "held-overhead-B/point")
		b.ReportMetric(float64(held.slack)/perPoint, "held-slack-B/point")
		b.ReportMetric(float64(held.payload+held.index+held.overhead+held.slack)/perPoint, "held-B/point")
	}
	if os.Getenv("V2_YOUNG_PART_HEAP") == "1" {
		b.StopTimer()
		with := youngSettledHeap()
		for i := range owners {
			owners[i].ram = nil
		}
		without := youngSettledHeap()
		runtime.KeepAlive(&owners)
		b.ReportMetric((float64(with)-float64(without))/perPoint, "released-heap-B/point")
		reportHeld()
		return
	}
	var sealBytes uint64
	for _, o := range owners {
		sealBytes += o.sealed
	}
	var merged [youngOwners]v2part.Descriptor
	mergeCPU = phase("merge", func() {
		runOwners(parallelMerges, func(i int, o *youngReplayOwner) error {
			path := filepath.Join(o.dir, "merged.sst")
			var err error
			if arm != "A" {
				merged[i], err = mergeYoungParts(path, o.ram, 0, 0, true, catalog)
				o.ram = nil
			} else {
				merged[i], err = mergeParts(context.Background(), o.dir, path, o.disk, 0, 0, true, nil, catalog.partDict(), catalog)
			}
			return err
		})
	})
	b.StopTimer()
	var mergedBytes uint64
	for i, d := range merged {
		mergedBytes += d.Bytes
		b.Logf("owner %d merged %x bytes=%d", i, d.SHA256, d.Bytes)
	}
	million := 1e6 / float64(totalPoints)
	b.ReportMetric((planCPU+sealCPU+mergeCPU)*million, "CPU-s/1M-points")
	b.ReportMetric(planCPU*million, "plan-CPU-s/1M")
	b.ReportMetric(sealCPU*million, "seal-output-CPU-s/1M")
	b.ReportMetric(mergeCPU*million, "first-merge-CPU-s/1M")
	b.ReportMetric(float64(sealBytes)/float64(totalPoints), "seal-SST-B/point")
	b.ReportMetric(float64(mergedBytes)/float64(totalPoints), "merged-SST-B/point")
	reportHeld()
	b.ReportMetric(float64(baseHeap)/(1<<20), "base-heap-MiB")
	b.ReportMetric(float64(peakHeap.Load())/(1<<20), "peak-heap-MiB")
	b.ReportMetric(float64(totalPoints), "points/op")
}
