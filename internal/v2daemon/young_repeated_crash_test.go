package v2daemon

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/internal/v2read"
	"github.com/go-graphite/go-carbon/points"
)

const (
	crashSpillNames  = 512
	crashSpillPoints = 24
)

type youngCrashCut struct {
	stage string
	seals int
	hit   int
	spill bool
}

func repeatedYoungCuts() []youngCrashCut {
	rng := rand.New(rand.NewPCG(0x71a1, 0xc07))
	cuts := make([]youngCrashCut, 0, 25)
	for _, stage := range []string{"young-published", "young-output-written", "young-output-installed", "young-l0-retired", "quota-spill"} {
		for range 5 {
			cut := youngCrashCut{stage: stage, seals: 3 + rng.IntN(8), hit: 1, spill: stage == "quota-spill"}
			if stage == "young-output-written" {
				cut.hit += rng.IntN(2)
			}
			if cut.spill {
				cut.stage = "young-output-written"
			}
			cuts = append(cuts, cut)
		}
	}
	rng.Shuffle(len(cuts), func(i, j int) { cuts[i], cuts[j] = cuts[j], cuts[i] })
	return cuts
}

// Repeat real process loss on the same pair of stores. Each child leaves
// behind all the inputs for that iteration, including the incoming L0 packet
// when quota eviction was interrupted. Each parent open starts a new epoch.
func TestYoungTierRepeatedKillRecovery(t *testing.T) {
	t.Setenv("CORE_MERGE_WORKERS", "0")
	old := v2part.IDKeys.Swap(true)
	defer v2part.IDKeys.Store(old)
	cuts := repeatedYoungCuts()
	if root := os.Getenv("V2_YOUNG_CRASH_ROOT"); root != "" {
		round, err := strconv.Atoi(os.Getenv("V2_YOUNG_CRASH_ROUND"))
		if err != nil || round < 0 || round >= len(cuts) {
			t.Fatalf("invalid crash round %d: %v", round, err)
		}
		runYoungCrashChild(t, root, os.Getenv("V2_YOUNG_CRASH_ARM"), round, cuts[round])
		return
	}
	if testing.Short() {
		// Rounds build on the same stores, so -short keeps a prefix.
		cuts = cuts[:8]
	}
	control, young := t.TempDir(), t.TempDir()
	for round, cut := range cuts {
		if !t.Run(fmt.Sprintf("%02d", round), func(t *testing.T) {
			var oracle []uint64
			var sawSpillNames bool
			for _, prior := range cuts[:round+1] {
				sawSpillNames = sawSpillNames || prior.spill
			}
			for _, arm := range []struct {
				label, root string
				quota       uint64
			}{
				{"A", control, 0},
				{"B", young, lifecycleQuota(crashSpillNames + 2)},
			} {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestYoungTierRepeatedKillRecovery$")
				cmd.Env = append(os.Environ(), "V2_YOUNG_CRASH_ROOT="+arm.root,
					"V2_YOUNG_CRASH_ROUND="+strconv.Itoa(round), "V2_YOUNG_CRASH_ARM="+arm.label)
				out, err := cmd.CombinedOutput()
				timedOut := ctx.Err() != nil
				cancel()
				_, receipt, reached := strings.Cut(string(out), "YOUNG_CUT ")
				if timedOut || !killedBySIGKILL(err) || !reached {
					t.Fatalf("arm %s missed cut %+v: %v\n%s", arm.label, cut, err, out)
				}
				bits, reopen, pending := auditYoungReopen(t, arm.root, arm.quota, round, cut, sawSpillNames)
				if arm.label == "A" {
					oracle = bits
				} else if !slices.Equal(bits, oracle) {
					t.Fatalf("arm B changed raw or coarse renders: compared %d against %d words", len(bits), len(oracle))
				}
				if files := youngCrashFiles(t, arm.root, "l0", "l0-*[0-9]"); files != 0 {
					t.Fatalf("arm %s left %d L0 runs after clean recovery close", arm.label, files)
				}
				t.Logf("CRASH when=%s round=%d arm=%s open_render_us=%d words=%d pending=%d %s",
					time.Now().In(time.FixedZone("CET", 3600)).Format("15:04:05"),
					round, arm.label, reopen.Microseconds(), len(bits), pending, strings.TrimSpace(receipt))
			}
		}) {
			return
		}
	}
}

func auditYoungReopen(t *testing.T, root string, quota uint64, round int, cut youngCrashCut, sawSpillNames bool) ([]uint64, time.Duration, uint64) {
	t.Helper()
	begin := time.Now()
	store, reader := openYoungRecovery(t, root, quota, v2core.Hooks{})
	defer closeYoungRecovery(t, store, reader)
	bits := repeatedYoungRender(t, store, reader, round, cut, sawSpillNames)
	return bits, time.Since(begin), checkYoungRecoveryFiles(t, store, root)
}

func runYoungCrashChild(t *testing.T, root, arm string, round int, cut youngCrashCut) {
	t.Helper()
	target, hit := cut.stage, cut.hit
	quota := lifecycleQuota(crashSpillNames + 2)
	if arm == "A" {
		target, hit, quota = "commit", 1, 0
	}
	var armed bool
	var outputs int
	hooks := v2core.Hooks{
		PartWritten: func(_ string, _ v2part.Descriptor, inputs []v2part.Descriptor) {
			outputs = len(inputs)
		},
		Stage: func(stage string) {
			if stage != target || !armed {
				return
			}
			hit--
			if hit != 0 {
				return
			}
			if arm == "B" && stage == "young-output-written" && (cut.spill && outputs != 0 || !cut.spill && outputs < 2) {
				panic(fmt.Sprintf("wrong young install: spill=%t inputs=%d", cut.spill, outputs))
			}
			fmt.Printf("YOUNG_CUT stage=%s hit=%d seals=%d spill=%t inputs=%d\n", stage, cut.hit, cut.seals, cut.spill, outputs)
			if err := syscall.Kill(os.Getpid(), syscall.SIGKILL); err != nil {
				panic(err)
			}
			select {}
		},
	}
	store, _ := openYoungRecovery(t, root, quota, hooks)
	batches := repeatedYoungApps(t, round, cut)
	for i, batch := range batches {
		armed = i == len(batches)-1 && (arm == "A" || cut.spill || cut.stage == "young-published")
		appendYoungRecoverySeal(t, store, batch)
	}
	if arm == "B" && !cut.spill {
		armed = true
		if _, err := store.Core.ForceMerge(); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatalf("missed %s at round %d with quota %d: %+v", target, round, quota, store.Core.Observe())
}

func repeatedYoungApps(t *testing.T, round int, cut youngCrashCut) [][]Application {
	t.Helper()
	base := round * 32
	apps := restartApps(t, base, base+2*cut.seals)
	singleArchive := func(name string) []byte {
		p, err := v2core.EncodeRollupPolicy(v2core.RollupPolicy{
			Name: v2part.ID(name), Group: "test.single",
			Config: sealrollup.Config{Method: sealrollup.Sum, Archives: []sealrollup.Archive{{Step: 1, Count: 120}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	single := singleArchive("replay.1")
	var seals [][]Application
	baseOrder := uint64(round+1) * 2048
	for i := range apps {
		a := &apps[i]
		a.Clock = a.Points[0].Timestamp + 10
		a.Order = baseOrder + uint64(i+1)
		if i%2 == 1 {
			a.Policy = single
			seals = append(seals, apps[i-1:i+1])
		}
	}
	if !cut.spill {
		return seals
	}
	spill := make([]Application, crashSpillNames)
	last := apps[len(apps)-1]
	for i := range spill {
		name := fmt.Sprintf("spill.metric-%03d", i)
		app := &spill[i]
		*app = Application{Name: name, Policy: singleArchive(name), Order: last.Order + uint64(i+1), Clock: last.Clock}
		for j := range crashSpillPoints {
			app.Points = append(app.Points, points.Point{
				Timestamp: last.Clock - int64((crashSpillPoints-j)*3),
				Value:     float64(i*crashSpillPoints + j),
			})
			app.Sequence = append(app.Sequence, app.Order*crashSpillPoints+uint64(j))
		}
	}
	return append(seals, spill)
}

func repeatedYoungRender(t *testing.T, store *Store, reader *v2read.Reader, round int, cut youngCrashCut, sawSpillNames bool) []uint64 {
	t.Helper()
	maxOrder := uint64((round+1)*2048 + 2*cut.seals)
	if cut.spill {
		maxOrder += crashSpillNames
	}
	p := store.Producers[0]
	if p.cursor != maxOrder || p.applyOrder != maxOrder {
		t.Fatalf("recovered cursor/order %d/%d, want %d", p.cursor, p.applyOrder, maxOrder)
	}
	names := []string{"replay.0", "replay.1"}
	wantNames := len(names)
	if sawSpillNames {
		wantNames += crashSpillNames
		for i := range crashSpillNames {
			names = append(names, fmt.Sprintf("spill.metric-%03d", i))
		}
	}
	ctx := context.Background()
	got, err := reader.Names(ctx)
	if err != nil || len(got) != wantNames || !slices.Equal(got, names) {
		t.Fatalf("recovered discovery count %d, want %d: %v", len(got), wantNames, err)
	}
	last := int64(10_000 + 32*round + 2*cut.seals - 1)
	now := last + 11
	var bits []uint64
	for i, name := range names {
		from := last - 90
		if name == "replay.0" {
			from = last - 200 // Force coarse history on the multi-archive name.
		}
		err := reader.FetchMany(ctx, []string{name}, from, now, now+1, func(_ string, s *v2read.Series) error {
			if s == nil {
				return fmt.Errorf("nil series for %s", name)
			}
			bits = append(bits, uint64(s.From), uint64(s.Until), uint64(s.Step))
			for _, value := range s.Values {
				bits = append(bits, math.Float64bits(value))
			}
			if cut.spill && i >= 2 {
				at := last + 7 - s.From
				want := float64((i-1)*crashSpillPoints - 1)
				if s.Step != 1 || at < 0 || at >= int64(len(s.Values)) || s.Values[at] != want {
					return fmt.Errorf("%s lost its last pre-cut point at %d, want %g", name, last+7, want)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(bits) < 100 || !slices.Contains(bits, math.Float64bits(float64(last-10_000+1)/4)) {
		t.Fatal("restart oracle lacks the latest replay point")
	}
	return bits
}

func checkYoungRecoveryFiles(t *testing.T, store *Store, root string) uint64 {
	t.Helper()
	obs := store.Core.Observe()
	if obs.YoungPartBytes != 0 || obs.YoungPartBytesHighWater != 0 {
		t.Fatalf("reopen retained young charge: %+v", obs)
	}
	if n := youngCrashFiles(t, root, ".merge-*"); n != 0 {
		t.Fatalf("reopen left %d young merge staging directories", n)
	}
	stats := store.Core.PartGCStats()[0]
	if n := youngCrashFiles(t, root, "parts", "*.sst"); uint64(n) != stats.LiveParts+stats.PendingParts || stats.Error != "" {
		t.Fatalf("untracked part files: on disk=%d stats=%+v", n, stats)
	}
	return stats.PendingParts
}

func youngCrashFiles(t *testing.T, root string, tail ...string) int {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(append([]string{root, "*", "core", "owner-*"}, tail...)...))
	if err != nil {
		t.Fatal(err)
	}
	return len(files)
}
