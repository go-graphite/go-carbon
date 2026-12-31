package v2daemon

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"math"
	"os"
	"runtime"
	"runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/internal/v2read"
	"github.com/go-graphite/go-carbon/points"
)

const (
	lifecycleNames = 16_384
	lifecycleSeals = 16
	lifecycleClock = 1_700_006_400
	lifecycleTTL   = 240 * time.Second
)

func lifecycleQuota(names int) uint64 { return uint64(names) * (1 << 30) / 10_000_000 }

// TestYoungTierLifecycle compares the whole fixture in the ordinary test run.
// For measurements, V2_YOUNG_LIFECYCLE selects churn, pressure or long in a
// fresh test process. Compare identical render digests with V2_YOUNG_ARM=A/B.
func TestYoungTierLifecycle(t *testing.T) {
	mode := os.Getenv("V2_YOUNG_LIFECYCLE")
	if mode == "" {
		a := runYoungLifecycle(t, "churn", "A", 512, 5)
		b := runYoungLifecycle(t, "churn", "B", 512, 5)
		if a != b {
			t.Fatalf("young lifecycle renders %x, disk renders %x", b, a)
		}
		return
	}
	arm := os.Getenv("V2_YOUNG_ARM")
	if arm != "A" && arm != "B" {
		t.Fatal("V2_YOUNG_ARM must be A or B")
	}
	cycles := 8
	switch mode {
	case "pressure", "churn":
	case "long":
		cycles = 160
	default:
		t.Fatalf("unknown lifecycle %q", mode)
	}
	digest := runYoungLifecycle(t, mode, arm, lifecycleNames, cycles)
	t.Logf("LIFECYCLE_DONE mode=%s arm=%s digest=%x", mode, arm, digest)
}

func lifecycleName(cohort, slot int) string {
	return fmt.Sprintf("lifecycle.cohort-%03d.metric-%05d", cohort, slot)
}

func lifecycleCohort(mode string, cycle int) int {
	// Churn adds unique names indefinitely. The long replay recycles the
	// same population only after three silent cycles, past the inactivity TTL.
	if mode == "long" {
		return cycle % 4
	}
	return cycle
}

func runYoungLifecycle(t *testing.T, mode, arm string, nameCount, cycles int) [sha256.Size]byte {
	t.Helper()
	if mode != "long" {
		t.Setenv("CORE_MERGE_WORKERS", "0")
	}
	old := v2part.IDKeys.Swap(true)
	defer v2part.IDKeys.Store(old)
	var quota uint64
	if arm == "B" {
		quota = lifecycleQuota(nameCount)
	}
	const owners = 4
	reader, err := v2read.New(owners, 64<<20, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	reader.Identities = &v2core.PolicyCatalog{}
	var clock atomic.Int64
	clock.Store(lifecycleClock)
	now := func() time.Time { return time.Unix(clock.Load(), 0) }
	reader.Now = now
	var youngPublished, youngWrites, sstBytes atomic.Uint64
	hooks := v2core.Hooks{IDKeys: true, Identities: reader.Identities, PublishPending: reader.PublishPending, Now: now,
		Stage: func(stage string) {
			switch stage {
			case "young-published":
				youngPublished.Add(1)
			case "young-output-written":
				youngWrites.Add(1)
			}
		},
		PartWritten: func(_ string, d v2part.Descriptor, _ []v2part.Descriptor) {
			sstBytes.Add(d.Bytes)
		},
	}
	if mode != "pressure" {
		hooks.Expire = func(_ v2core.RollupPolicy, _ v2core.RollupMetadata, _ time.Time) bool { return true }
		hooks.ExpiryTTL = func(v2core.RollupPolicy, time.Time) (time.Duration, time.Time) { return lifecycleTTL, time.Time{} }
	}
	cfg := l0Config()
	cfg.Shards, cfg.YoungPartBytes, cfg.Hooks = owners, quota, hooks
	store, err := Open(t.TempDir(), cfg)
	if err != nil {
		reader.Close()
		t.Fatal(err)
	}
	defer func() {
		reader.Close()
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()

	o := &applicationOwner{
		p: store.Producers[0],
		resolve: func(name string) ([]byte, error) {
			archives := []sealrollup.Archive{{Step: 10, Count: 12}, {Step: 30, Count: 8}}
			if strings.HasSuffix(name, "0") {
				archives = []sealrollup.Archive{{Step: 10, Count: 24}}
			}
			return v2core.EncodeRollupPolicy(v2core.RollupPolicy{
				Name: v2part.ID(name), Group: "lifecycle",
				Config: sealrollup.Config{Method: sealrollup.Average, XFilesFactor: .25, Archives: archives},
			})
		},
		reject: func(name string, err error) { t.Fatalf("reject %q: %v", name, err) },
	}
	names := make([]string, nameCount)
	lastTick := make([]int, nameCount)
	half := nameCount / 2
	for i := range names {
		names[i] = lifecycleName(0, i)
	}
	const packet = 512
	var batchNames [packet]string
	var batchPoints [packet]points.Point
	pointCount := func(tick int) int { return tick * (nameCount * 1616) / 6000 }
	value := func(slot, tick int) float64 { return float64((slot+13*tick)%997) / 4 }
	ingest := func(tick int) {
		stamp := int64(lifecycleClock + 10*tick)
		clock.Store(stamp)
		end := pointCount(tick + 1)
		for off := pointCount(tick); off < end; off += packet {
			n := min(packet, end-off)
			for i := range n {
				slot := ((off + i) * 707129) & (nameCount - 1)
				batchNames[i] = names[slot]
				batchPoints[i] = points.Point{Timestamp: stamp, Value: value(slot, tick)}
				lastTick[slot] = tick
			}
			if err := o.Append(batchNames[:n], nil, batchPoints[:n], nil, stamp); err != nil {
				t.Fatal(err)
			}
		}
		if err := o.Flush(); err != nil {
			t.Fatal(err)
		}
	}

	digest := sha256.New()
	var expired, survived int
	const samples = 32
	probeSlot := func(i int) int { return half + i*half/samples + i%3 }
	type probe struct {
		name       string
		slot, tick int
	}
	var silent [samples]probe
	for cycle := range cycles {
		first := cycle * lifecycleSeals
		end := first + lifecycleSeals
		latency := make([]time.Duration, 0, lifecycleSeals)
		reads := make([]time.Duration, 0, samples)
		before := store.Core.Observe()
		cpu := prodShapeCPU(t)
		var readCPU float64
		io := prodShapeIO(t)
		startStats := lifecycleRuntime()
		initialWrites, initialPublished, initialSST := youngWrites.Load(), youngPublished.Load(), sstBytes.Load()
		var rssPeak, youngLivePeak uint64
		if mode != "pressure" && cycle > 0 {
			for i := range silent {
				slot := probeSlot(i)
				silent[i] = probe{names[slot], slot, lastTick[slot]}
			}
			for i := half; i < nameCount; i++ {
				names[i] = lifecycleName(lifecycleCohort(mode, cycle), i)
			}
		}
		for tick := first; tick < end; tick++ {
			begin := time.Now()
			ingest(tick)
			latency = append(latency, time.Since(begin))
			current := store.Core.Observe()
			if current.YoungPartBytes > quota || current.YoungPartBytesHighWater > quota {
				t.Fatalf("tick %d exceeded quota %d: %+v", tick, quota, current)
			}
			youngLivePeak = max(youngLivePeak, current.YoungPartBytes)
			rssPeak = max(rssPeak, lifecycleRSS(t))
			if tick != first || mode == "pressure" || cycle == 0 {
				continue
			}
			// The replaced names are silent but still inside raw retention,
			// even after older young seals were evicted by the new writes.
			startRead := prodShapeCPU(t)
			for _, p := range silent {
				lifecycleRender(t, reader, digest, p.name, p.tick, clock.Load(), value(p.slot, p.tick))
				survived++
			}
			readCPU += prodShapeCPU(t) - startRead
		}
		intakeWrites := youngWrites.Load() - initialWrites
		startRead := prodShapeCPU(t)
		for i := range samples {
			slot := ((pointCount(end) - 1 - i*(pointCount(end)-pointCount(end-1))/samples) * 707129) & (nameCount - 1)
			reads = append(reads, lifecycleRender(t, reader, digest, names[slot], lastTick[slot], clock.Load(), value(slot, lastTick[slot])))
		}
		readCPU += prodShapeCPU(t) - startRead
		if mode != "long" {
			if _, err := store.Core.ForceMerge(); err != nil {
				t.Fatal(err)
			}
		}
		cpu = prodShapeCPU(t) - cpu - readCPU
		outIO := prodShapeIO(t)
		endStats := lifecycleRuntime()
		after := store.Core.Observe()
		count := after.CommittedPoints - before.CommittedPoints
		if want := uint64(pointCount(end) - pointCount(first)); count != want {
			t.Fatalf("cycle %d committed %d points, want %d", cycle, count, want)
		}
		var parts, retiredParts, removedParts uint64
		for _, stat := range store.Core.PartGCStats() {
			if stat.Error != "" {
				t.Fatal(stat.Error)
			}
			parts += stat.LiveParts
			retiredParts += stat.PendingParts
			removedParts += stat.RemovedParts
		}
		rss := lifecycleRSS(t)
		if mode != "pressure" && cycle >= 2 {
			for i := range samples {
				name := lifecycleName(lifecycleCohort(mode, cycle-2), probeSlot(i))
				err := reader.FetchMany(context.Background(), []string{name}, clock.Load()-30, clock.Load()+10, clock.Load()+10,
					func(string, *v2read.Series) error { return nil })
				if !errors.Is(err, v2read.ErrNotFound) {
					t.Fatalf("expired name %q still fetchable: %v", name, err)
				}
				entry, ok := store.Core.Dictionary().Lookup("lifecycle", v2part.Route(v2part.ID(name)), []byte(name))
				if !ok || !entry.Deleted() {
					t.Fatalf("expiry of %q did not reach the dictionary", name)
				}
				expired++
			}
		}
		if cycle == cycles-1 && os.Getenv("V2_YOUNG_CALIBRATE") == "1" {
			runtime.GC()
			runtime.GC()
			calibration := lifecycleRuntime()
			t.Logf("LIFECYCLE_LIMIT live=%d go=%d quota=%d limit=%d", calibration.live, calibration.memory, lifecycleQuota(nameCount), calibration.live+lifecycleQuota(nameCount))
			return [sha256.Size]byte{}
		}
		if os.Getenv("V2_YOUNG_LIFECYCLE") != "" {
			t.Logf("LIFECYCLE mode=%s arm=%s cycle=%d when=%s points=%d cpu=%.6f gc=%.6f gcs=%d limiter=%d live=%d go=%d memlimit=%d rss=%d peak_rss=%d young=%d young_peak=%d admissions=%d intake_installs=%d parts=%d retired_parts=%d removed_parts=%d write=%d sst=%d seal_p99_us=%.1f render_p99_us=%.1f survived=%d expired=%d bound_names=%d",
				mode, arm, cycle, time.Now().In(time.FixedZone("CET", 3600)).Format("15:04:05"),
				count, cpu, endStats.gc-startStats.gc, endStats.cycles-startStats.cycles, endStats.limiter, endStats.live, endStats.memory, endStats.limit,
				rss, max(rss, rssPeak), youngLivePeak, after.YoungPartBytesHighWater, youngPublished.Load()-initialPublished,
				intakeWrites, parts, retiredParts, removedParts, outIO.dirtied-io.dirtied, sstBytes.Load()-initialSST,
				lifecycleP99(latency), lifecycleP99(reads), survived, expired, o.names.Len())
		}
	}
	stats := store.Core.Observe()
	if arm == "B" && (stats.YoungPartBytesHighWater == 0 || youngPublished.Load() == 0 || youngWrites.Load() == 0) {
		t.Fatalf("fixture missed young publication or install: %+v", stats)
	}
	if mode != "pressure" && (survived != samples*(cycles-1) || expired != samples*(cycles-2)) {
		t.Fatalf("fixture missed silent or expired names: survived=%d expired=%d", survived, expired)
	}
	// Check every active name at the end of the run, including all values
	// across the raw window and, where available, the coarse retention window.
	nowUnix := clock.Load() + 10
	for _, seconds := range []int64{90, 200} {
		for i := 0; i < len(names); i += packet {
			cohort := names[i:min(len(names), i+packet)]
			err := reader.FetchMany(context.Background(), cohort, nowUnix-seconds, nowUnix, nowUnix,
				func(name string, s *v2read.Series) error {
					if s == nil {
						return fmt.Errorf("missing active series %q", name)
					}
					lifecycleDigest(digest, name, s)
					return nil
				})
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	return [sha256.Size]byte(digest.Sum(nil))
}

func lifecycleRender(t *testing.T, r *v2read.Reader, digest hash.Hash, name string, tick int, clock int64, want float64) time.Duration {
	t.Helper()
	stamp := int64(lifecycleClock + 10*tick)
	found := false
	start := time.Now()
	err := r.FetchMany(context.Background(), []string{name}, stamp-20, stamp+10, clock+10, func(_ string, s *v2read.Series) error {
		if s == nil {
			return nil
		}
		lifecycleDigest(digest, name, s)
		for i, value := range s.Values {
			if s.From+int64(i)*s.Step == stamp {
				found = math.Float64bits(value) == math.Float64bits(want)
			}
		}
		return nil
	})
	elapsed := time.Since(start)
	if err != nil || !found {
		t.Fatalf("render %s at %d with clock %d: wanted %g, found %t, %v", name, stamp, clock, want, found, err)
	}
	return elapsed
}

func lifecycleDigest(digest hash.Hash, name string, s *v2read.Series) {
	digest.Write([]byte(name))
	var bits [8]byte
	for _, field := range []int64{s.From, s.Until, s.Step} {
		binary.LittleEndian.PutUint64(bits[:], uint64(field))
		digest.Write(bits[:])
	}
	for _, value := range s.Values {
		binary.LittleEndian.PutUint64(bits[:], math.Float64bits(value))
		digest.Write(bits[:])
	}
}

type lifecycleRuntimeStats struct {
	gc                                   float64
	cycles, live, limiter, limit, memory uint64
}

func lifecycleRuntime() lifecycleRuntimeStats {
	s := []metrics.Sample{
		{Name: "/cpu/classes/gc/total:cpu-seconds"},
		{Name: "/gc/cycles/total:gc-cycles"},
		{Name: "/gc/heap/live:bytes"},
		{Name: "/gc/limiter/last-enabled:gc-cycle"},
		{Name: "/gc/gomemlimit:bytes"},
		{Name: "/memory/classes/total:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
	}
	metrics.Read(s)
	return lifecycleRuntimeStats{s[0].Value.Float64(), s[1].Value.Uint64(), s[2].Value.Uint64(), s[3].Value.Uint64(), s[4].Value.Uint64(),
		s[5].Value.Uint64() - s[6].Value.Uint64()}
}

func lifecycleRSS(t *testing.T) uint64 {
	t.Helper()
	data, err := os.ReadFile("/proc/self/status")
	if errors.Is(err, os.ErrNotExist) {
		return 0
	}
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		if fields := strings.Fields(line); len(fields) == 3 && fields[0] == "VmRSS:" {
			n, err := strconv.ParseUint(fields[1], 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return n * 1024
		}
	}
	t.Fatal("VmRSS absent from /proc/self/status")
	return 0
}

func lifecycleP99(samples []time.Duration) float64 {
	slices.Sort(samples)
	return float64(samples[(len(samples)*99+99)/100-1].Nanoseconds()) / 1e3
}
