package downsize

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"testing"
	"time"
)

// fixtureSlotProof hashes the points a proof scope covers. The caller holds f.mu.
func fixtureSlotProof(f *proofFixture, tag, host, name string, from, until int64, keep func(step, ts int64) bool) string {
	hash := sha256.New()
	fmt.Fprintln(hash, tag, host, name, from, until, f.store(host).archives[name])
	var steps []int64
	for step := range f.store(host).points[name] {
		steps = append(steps, step)
	}
	sort.Slice(steps, func(i, j int) bool { return steps[i] < steps[j] })
	for _, step := range steps {
		var times []int64
		for ts := range f.store(host).points[name][step] {
			if keep(step, ts) {
				times = append(times, ts)
			}
		}
		sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
		for _, ts := range times {
			fmt.Fprintln(hash, step, ts, math.Float64bits(f.store(host).points[name][step][ts]))
		}
	}
	return hex.EncodeToString(hash.Sum(nil))
}

// containedProofs models proof-v3: only slots lying wholly inside [from, until).
func containedProofs(f *proofFixture, incarnation, host string, names []string, from, until int64) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(names))
	for i, n := range names {
		if !f.unknown[n] {
			out[i] = fixtureSlotProof(f, "contained "+incarnation, host, n, from, until, func(step, ts int64) bool { return ts >= from && ts+step <= until })
		}
	}
	return out
}

type containedProofFixture struct {
	*boundedProofFixture
	v2Only bool // a store build without proof-v3
}

func (f *containedProofFixture) ContainedWindowProofsPresence(_ context.Context, host string, names []string, from, until int64) ([]string, []bool, error) {
	if f.legacy || f.v2Only {
		return nil, nil, errSyncNoProof
	}
	return containedProofs(f.proofFixture, f.incarnation, host, names, from, until), nil, nil
}

// Hourly and daily archives: the daily slot holding the horizon also covers
// time after it, like a rollup still taking live points.
func containedFixture(t *testing.T, v2Only bool) (*containedProofFixture, syncOptions) {
	t.Helper()
	base, o := frontierFixture(t)
	for _, host := range []string{syncT, syncD1, syncD2} {
		for i := range 20 {
			base.put(host, fmt.Sprintf("metric.%02d", i), []syncArchive{{3600, 240}, {86400, 30}})
		}
	}
	delete(base.store(syncT).points["metric.19"][3600], syncTestNow-5*3600)
	return &containedProofFixture{boundedProofFixture: &boundedProofFixture{proofFixture: base, incarnation: "durable"}, v2Only: v2Only}, o
}

// The verification horizon is syncTestNow (settle 0); the daily slot starting
// at spanning covers it. Writes after the horizon land only in slots that end
// after it and keep every completed observation. Any changed slot ending at or
// before the horizon still reopens its name.
func TestSyncContainedProofKeepsHistoryAfterLaterWrites(t *testing.T) {
	t.Parallel()
	spanning := syncTestNow / 86400 * 86400
	for _, tc := range []struct {
		name   string
		v2Only bool
		change func(*proofFixture)
		reopen bool
	}{
		{name: "target_live_write_after_horizon", change: func(f *proofFixture) {
			f.store(syncT).points["metric.02"][3600][syncTestNow+3600] = 42
			f.store(syncT).points["metric.02"][86400][spanning] = 42
		}},
		{name: "donor_rollup_spanning_horizon", change: func(f *proofFixture) { f.store(syncD1).points["metric.02"][86400][spanning] = 42 }},
		{name: "proof_v2_store_reopens_spanning_rollup", v2Only: true, change: func(f *proofFixture) { f.store(syncT).points["metric.02"][86400][spanning] = 42 }, reopen: true},
		{name: "late_point_before_horizon", change: func(f *proofFixture) { f.store(syncT).points["metric.02"][3600][syncTestNow-5*3600] = 42 }, reopen: true},
		{name: "slot_ending_at_horizon", change: func(f *proofFixture) { f.store(syncT).points["metric.02"][3600][syncTestNow-3600] = 42 }, reopen: true},
		{name: "rollup_ending_before_horizon", change: func(f *proofFixture) { f.store(syncT).points["metric.02"][86400][spanning-86400] = 42 }, reopen: true},
		{name: "donor_overwrite_before_horizon", change: func(f *proofFixture) { f.store(syncD2).points["metric.02"][3600][syncTestNow-7*3600] = 42 }, reopen: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f, o := containedFixture(t, tc.v2Only)
			if err := runSync(context.Background(), o, f); !errors.Is(err, ErrSyncResidual) {
				t.Fatal(err)
			}
			f.seen = map[string]bool{}
			tc.change(f.proofFixture)
			o.now = func() time.Time { return time.Unix(syncTestNow+2*3600, 0) }
			if err := runSync(context.Background(), o, f); !errors.Is(err, ErrSyncResidual) {
				t.Fatal(err)
			}
			want := []string{"metric.19"}
			if tc.reopen {
				want = []string{"metric.02", "metric.19"}
			}
			if got := seenProofNames(f.proofFixture); !reflect.DeepEqual(got, want) {
				t.Fatalf("hashed %v want %v", got, want)
			}
		})
	}
}

type containedRedoHarness struct {
	*redoHarness
	incarnation string
}

func (f *containedRedoHarness) ContainedWindowProofsPresence(_ context.Context, host string, names []string, from, until int64) ([]string, []bool, error) {
	return containedProofs(f.proofFixture, f.incarnation, host, names, from, until), nil, nil
}

func (f *containedRedoHarness) WindowProofs(_ context.Context, host string, names []string, from, until int64) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = fixtureSlotProof(f.proofFixture, "bounded "+f.incarnation, host, n, from, until, func(_, ts int64) bool { return ts >= from && ts < until })
	}
	return out, nil
}

// The incident shape: a sync stopped inside its verify round resumes after the
// target took live writes for names it had already verified. No completed
// backend comparison repeats and done does not fall back.
func TestSyncContainedProofResumeAfterLiveWritesRepeatsNothing(t *testing.T) {
	t.Parallel()
	h, o := newRedoHarness(t, unsyncedStateDir(t))
	f := &containedRedoHarness{redoHarness: h, incarnation: "durable"}
	for _, host := range []string{syncT, syncD1} {
		for i := range 6 {
			f.put(host, fmt.Sprintf("metric.%02d", i), []syncArchive{{3600, 240}, {86400, 30}})
		}
	}
	delete(f.store(syncT).archives, "metric.05")
	delete(f.store(syncT).points, "metric.05")
	o.noCopy = true
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f.cancel = cancel
	f.kill = func(op string, names []string) bool {
		return op == "digest" && len(names) > 0 && names[0] >= "metric.02"
	}
	if err := runSync(ctx, o, f); !errors.Is(err, context.Canceled) {
		t.Fatalf("kill: %v", err)
	}
	before := f.snapshot()
	if len(before) == 0 {
		t.Fatal("no completed backend work before interruption")
	}
	saved := redoProgress(t, o.state)
	f.kill = nil
	// Live writes after the horizon to names already verified, on the target.
	spanning := syncTestNow / 86400 * 86400
	f.mu.Lock()
	for _, n := range []string{"metric.00", "metric.01"} {
		f.store(syncT).points[n][3600][syncTestNow+3600] = 42
		f.store(syncT).points[n][86400][spanning] = 42
	}
	f.mu.Unlock()
	o.now = func() time.Time { return time.Unix(syncTestNow+2*3600, 0) }
	if err := runSync(context.Background(), o, f); err != nil && !errors.Is(err, ErrSyncResidual) {
		t.Fatal(err)
	}
	assertNoRedoCalls(t, before, f.snapshot())
	if got := redoProgress(t, o.state); got.Done < saved.Done {
		t.Fatalf("done regressed: %d -> %d", saved.Done, got.Done)
	}
}

// A resume later than the saved scope compares the slots the first run did:
// those ending by the horizon, never a slot spanning it.
func TestSyncResumedHistoryStopsAtLastSlotBeforeHorizon(t *testing.T) {
	t.Parallel()
	f, o := newRedoHarness(t, unsyncedStateDir(t))
	o.noCopy = true
	o.settle = 30 * time.Minute // horizon syncTestNow-1800 splits an hourly slot
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f.cancel = cancel
	f.kill = func(op string, names []string) bool {
		return op == "digest" && len(names) > 0 && names[0] >= "metric.02"
	}
	if err := runSync(ctx, o, f); !errors.Is(err, context.Canceled) {
		t.Fatalf("kill: %v", err)
	}
	f.kill = nil
	o.now = func() time.Time { return time.Unix(syncTestNow+2*3600, 0) }
	if err := runSync(context.Background(), o, f); err != nil && !errors.Is(err, ErrSyncResidual) {
		t.Fatal(err)
	}
	// The unaligned horizon itself is never a history bound; a restart gap
	// window ends at the resume's own now-settle and is checked elsewhere.
	aligned := 0
	for call := range f.snapshot() {
		// resolveAbsent's 24 h presence probe counts points; it is not history.
		if call.Op != "digest" && call.Op != "fetch" || call.Until-call.From == 86400 {
			continue
		}
		if call.Until == syncTestNow-1800 {
			t.Fatalf("compared a slot spanning the horizon: %+v", call)
		}
		if call.Name >= "metric.02" && call.Until == syncTestNow-3600 {
			aligned++
		}
	}
	if aligned == 0 {
		t.Fatal("resume compared no history up to the last slot before the horizon")
	}
}
