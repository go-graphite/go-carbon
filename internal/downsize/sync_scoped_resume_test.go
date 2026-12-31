package downsize

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
)

// A terminal round followed by saved window resolutions used to start a new
// generation against the whole catalog, including names already proved clean.
func TestSyncResolvedWindowResumeOnlyRechecksResiduals(t *testing.T) {
	t.Parallel()
	f := newFakeSync()
	o := convergeOptions(t)
	o.windows = syncRanges{{"gap", syncTestNow - 7200, syncTestNow - 3600}}
	o.fullHistory = false
	schema := []syncArchive{{60, 10000}}
	for _, host := range []string{syncT, syncP} {
		f.put(host, "clean", schema)
		f.put(host, "hole", schema)
	}
	delete(f.store(syncT).points["hole"][60], int64(syncTestNow-6000))
	o.noCopy = true
	if err := runSync(context.Background(), o, f); !errors.Is(err, ErrSyncResidual) {
		t.Fatal(err)
	}
	identity, _ := syncIdentity(o)
	j, err := openSyncJournal(filepath.Join(o.state, "sync.jsonl"), identity)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range []syncRow{
		{Kind: "window-selected", Round: 1, Source: syncP, Skipped: []syncSkip{{"hole", syncWindowSelectionReason}}, SelectionComplete: true},
		{Kind: "window-resolved", Round: 1, Source: syncP, Selected: []string{"hole"}},
	} {
		if err := j.append(row); err != nil {
			t.Fatal(err)
		}
	}
	j.close()
	o.noCopy = false
	b := &resumeDigestWatch{fakeSync: f}
	if err := runSync(context.Background(), o, b); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(b.clean, []string(nil)) {
		t.Fatalf("reverified completed names: %v", b.clean)
	}
}

type resumeDigestWatch struct {
	*fakeSync
	clean []string
}

func (b *resumeDigestWatch) Digest(ctx context.Context, host string, names []string, from, until int64) (map[string][]syncDigest, error) {
	b.mu.Lock()
	for _, n := range names {
		if n == "clean" {
			b.clean = append(b.clean, n)
		}
	}
	b.mu.Unlock()
	return b.fakeSync.Digest(ctx, host, names, from, until)
}

func TestReadyResumeRunsSavedChildBeforeRoot(t *testing.T) {
	t.Parallel()
	f, o, r := newReadyFixture(t, 100)
	identity, _ := syncIdentity(o)
	processes := map[string]readyProcess{}
	for host, start := range f.starts {
		if host == syncT || host == syncD1 || host == syncD2 || host == syncP {
			processes[host] = readyProcess{Start: start, Observed: syncTestNow - 10}
		}
	}
	cp := readyRecovery{Identity: identity, Scope: r.scope, State: "ready-recovery-123-0", RestartWindow: true, Windows: syncRanges{{"restart", syncTestNow - 100, syncTestNow - 10}}, Processes: processes}
	if err := atomicStateJSON(filepath.Join(o.state, "ready-recovery.json"), cp); err != nil {
		t.Fatal(err)
	}
	rootErr := errors.New("root pass ran before saved recovery")
	err := runSyncReady(context.Background(), &o, r, f, func() error { return rootErr })
	if err != nil {
		t.Fatal(err)
	}
	if report := readReadyReport(t, o.state); report.Verdict != "READY" || report.ProofState != filepath.Join(o.state, cp.State) {
		t.Fatalf("lost child proof: %+v", report)
	}
}

func TestReadyResumePreparesBackendAndRejectsInvalidIntent(t *testing.T) {
	t.Parallel()
	for _, valid := range []bool{true, false} {
		t.Run(map[bool]string{true: "valid", false: "invalid scope"}[valid], func(t *testing.T) {
			f, o, r := newReadyFixture(t, 100)
			identity, _ := syncIdentity(o)
			processes := map[string]readyProcess{}
			for host, start := range f.starts {
				processes[host] = readyProcess{Start: start, Observed: syncTestNow - 10}
			}
			cp := readyRecovery{Identity: identity, Scope: r.scope, State: "ready-recovery-123-0", RestartWindow: true, Windows: syncRanges{{"gap", syncTestNow - 100, syncTestNow - 10}}, Processes: processes}
			if !valid {
				cp.Identity = "another scope"
			}
			if err := atomicStateJSON(filepath.Join(o.state, "ready-recovery.json"), cp); err != nil {
				t.Fatal(err)
			}
			prepared, root := false, false
			err := runSyncReadyPrepared(context.Background(), &o, r, f, func() error { prepared = true; return nil }, func() error { root = true; return errors.New("unexpected root pass") })
			if !prepared || root || (err == nil) != valid {
				t.Fatalf("prepare=%v root=%v err=%v", prepared, root, err)
			}
			if !valid && readReadyReport(t, o.state).Verdict != "NOT_READY" {
				t.Fatal("bad intent certified")
			}
		})
	}
}

func TestWindowResumeSetLegacySparseMembership(t *testing.T) {
	t.Parallel()
	o := convergeOptions(t)
	o.windows = syncRanges{{"gap", 1, 2}}
	if err := os.WriteFile(filepath.Join(o.state, "union.tsv"), []byte("a\t1\t1\nb\t1\t1\nc\t1\t1\nz\t1\t1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	j, err := openSyncJournal(filepath.Join(o.state, "sync.jsonl"), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer j.close()
	// b is never filled. A sparse later batch a..c must not clear its hole.
	for _, row := range []syncRow{
		{Kind: "verified", Round: 1, First: "a", Last: "z", Names: 4, Holes: []syncHole{{Name: "a"}, {Name: "b"}, {Name: "c"}}},
		{Kind: "copied", Phase: "fill", Round: 1, Names: 2, Selected: []string{"a", "c"}},
		{Kind: "verified", Round: 2, First: "a", Last: "c", Names: 2},
		{Kind: "verification-retry", Round: 2},
	} {
		if err := j.append(row); err != nil {
			t.Fatal(err)
		}
	}
	s := &syncer{o: o, j: j, verificationBase: 2, sum: syncSummary{Discovered: 4}}
	got, scoped, err := s.windowResumeSet()
	if err != nil || !scoped || !reflect.DeepEqual(got, []string{"b"}) {
		t.Fatalf("set=%v scoped=%v err=%v", got, scoped, err)
	}
	// The plan must survive an interrupted retry with the same names.
	got, scoped, err = s.windowResumeSet()
	if err != nil || !scoped || !reflect.DeepEqual(got, []string{"b"}) {
		t.Fatalf("resume set=%v scoped=%v err=%v", got, scoped, err)
	}
}

func TestWindowResumeSetRejectsIncompleteOriginalProof(t *testing.T) {
	t.Parallel()
	o := convergeOptions(t)
	o.windows = syncRanges{{"gap", 1, 2}}
	if err := os.WriteFile(filepath.Join(o.state, "union.tsv"), []byte("a\t1\t1\nb\t1\t1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	j, err := openSyncJournal(filepath.Join(o.state, "sync.jsonl"), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer j.close()
	if err := j.append(syncRow{Kind: "verified", Round: 1, First: "a", Last: "a", Names: 1}); err != nil {
		t.Fatal(err)
	}
	s := &syncer{o: o, j: j, verificationBase: 1, sum: syncSummary{Discovered: 2}}
	if _, _, err := s.windowResumeSet(); err == nil {
		t.Fatal("accepted missing original proof")
	}
	if _, err := s.setSource([]string{"not-in-catalog"}); err == nil {
		t.Fatal("silently dropped residual outside catalog")
	}
}

// Reuse clean data after a window repair, while metadata fences still detect
// another holder changing an unrelated name during the repair.
type repairedWindowProofWatch struct {
	*proofFixture
	repaired        atomic.Bool
	mutateOnce      sync.Once
	proofMu         sync.Mutex
	afterRepair     map[string]bool
	dataAfterRepair map[string]bool
}

func (b *repairedWindowProofWatch) CopyWindow(ctx context.Context, source, target string, names []string, journal string, windows syncRanges) (syncCopyResult, error) {
	result, err := b.fakeSync.CopyWindow(ctx, source, target, names, journal, windows)
	if err == nil {
		b.repaired.Store(true)
		b.mutateOnce.Do(func() {
			b.mu.Lock()
			defer b.mu.Unlock()
			delete(b.store(syncT).points["metric.02"][3600], syncTestNow-5*3600)
		})
	}
	return result, err
}
func (b *repairedWindowProofWatch) Digest(ctx context.Context, host string, names []string, from, until int64) (map[string][]syncDigest, error) {
	if b.repaired.Load() {
		b.proofMu.Lock()
		for _, n := range names {
			b.dataAfterRepair[n] = true
		}
		b.proofMu.Unlock()
	}
	return b.proofFixture.Digest(ctx, host, names, from, until)
}
func (b *repairedWindowProofWatch) Proofs(ctx context.Context, host string, names []string) ([]string, error) {
	if b.repaired.Load() {
		b.proofMu.Lock()
		for _, n := range names {
			b.afterRepair[n] = true
		}
		b.proofMu.Unlock()
	}
	return b.proofFixture.Proofs(ctx, host, names)
}
func TestSyncWindowRepairReusesCleanDataWithMutationFences(t *testing.T) {
	t.Parallel()
	f, o := frontierFixture(t)
	o.noCopy = false
	o.maxRounds = 0
	o.windows = syncRanges{{"gap", syncTestNow - 6*3600, syncTestNow - 4*3600}}
	b := &repairedWindowProofWatch{proofFixture: f, afterRepair: map[string]bool{}, dataAfterRepair: map[string]bool{}}
	if err := runSync(context.Background(), o, b); err != nil {
		t.Fatal(err)
	}
	var names []string
	for n := range b.afterRepair {
		names = append(names, n)
	}
	sort.Strings(names)
	if len(names) != 20 {
		t.Fatalf("did not check all mutation fences: %v", names)
	}
	if got := sortedKeys(b.dataAfterRepair); !reflect.DeepEqual(got, []string{"metric.02", "metric.19"}) {
		t.Fatalf("reverified data %v, want only repaired and concurrently changed names", got)
	}
	if _, ok := b.store(syncT).points["metric.02"][3600][syncTestNow-5*3600]; !ok {
		t.Fatal("concurrent mutation was certified clean")
	}
}

func TestWindowResumePreservesHolesFromInterruptedBroadRetry(t *testing.T) {
	t.Parallel()
	o := convergeOptions(t)
	o.windows = syncRanges{{"gap", 1, 2}}
	if err := os.WriteFile(filepath.Join(o.state, "union.tsv"), []byte("a\t1\t1\nb\t1\t1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	j, err := openSyncJournal(filepath.Join(o.state, "sync.jsonl"), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer j.close()
	for _, row := range []syncRow{
		{Kind: "verified", Round: 1, First: "a", Last: "b", Names: 2},
		{Kind: "verification-retry", Round: 1},
		{Kind: "verified", Round: 2, First: "b", Last: "b", Names: 1, Holes: []syncHole{{Name: "b"}}},
	} {
		if err := j.append(row); err != nil {
			t.Fatal(err)
		}
	}
	s := &syncer{o: o, j: j, verificationBase: 1, sum: syncSummary{Discovered: 2}}
	for range 2 {
		got, scoped, err := s.windowResumeSet()
		if err != nil || !scoped || !reflect.DeepEqual(got, []string{"b"}) {
			t.Fatalf("lost interrupted hole: %v %v %v", got, scoped, err)
		}
	}
}

type interruptedWindowFill struct {
	*fakeSync
	copiesByDonor map[string]int
	secondJournal string
	readCount     atomic.Int64
	stop          error
}

func (b *interruptedWindowFill) Digest(ctx context.Context, host string, names []string, from, until int64) (map[string][]syncDigest, error) {
	b.readCount.Add(1)
	return b.fakeSync.Digest(ctx, host, names, from, until)
}

func (b *interruptedWindowFill) CopyWindow(ctx context.Context, source, target string, names []string, journal string, windows syncRanges) (syncCopyResult, error) {
	if source == syncP {
		b.secondJournal = journal
		return syncCopyResult{Failed: names}, b.stop
	}
	b.copiesByDonor[source]++
	return b.fakeSync.CopyWindow(ctx, source, target, names, journal, windows)
}

func TestSyncWindowResumeEnteredFill(t *testing.T) {
	t.Parallel()
	o := convergeOptions(t)
	o.rescanAll = false
	o.windows = syncRanges{{"gap", syncTestNow - 7200, syncTestNow - 3600}}
	f := newFakeSync()
	schema := []syncArchive{{60, 10000}}
	ring, owns := ownedTestRing(t, o.state)
	o.ring = ring
	// Include a non-owned catalog name between two owned names so replay
	// must use the same membership as the original scoped verifier.
	var first, outside, second string
	for i := 0; second == ""; i++ {
		name := fmt.Sprintf("metric.%04d", i)
		switch {
		case first == "" && owns(name):
			first = name
		case first != "" && outside == "" && !owns(name):
			outside = name
		case outside != "" && owns(name):
			second = name
		}
	}
	f.put(syncD1, outside, schema)
	f.put(syncT, outside, schema)
	for donor, name := range map[string]string{syncD1: first, syncP: second} {
		f.put(donor, name, schema)
		f.put(syncT, name, schema)
		delete(f.store(syncT).points[name][60], int64(syncTestNow-6000))
	}
	b := &interruptedWindowFill{fakeSync: f, copiesByDonor: map[string]int{}, stop: errors.New("stop mid fill")}
	if err := runSync(t.Context(), o, b); !errors.Is(err, b.stop) {
		t.Fatal(err)
	}
	prior := redoProgress(t, o.state)
	if prior.Phase != "fill" || prior.Round != 1 || prior.Done != 1 || prior.Total != 2 || b.secondJournal == "" {
		t.Fatalf("fixture did not stop in b486-style fill: %+v", prior)
	}
	originalJournal := b.secondJournal
	b.secondJournal = ""
	b.readCount.Store(0)
	if err := runSync(t.Context(), o, b); !errors.Is(err, b.stop) {
		t.Fatal(err)
	}
	current := redoProgress(t, o.state)
	t.Logf("resume phase=%s round=%d verification reads=%d completed donor copies=%d", current.Phase, current.Round, b.readCount.Load(), b.copiesByDonor[syncD1])
	if current.Phase != "fill" || current.Round != prior.Round || current.Done != prior.Done || current.Total != prior.Total ||
		b.readCount.Load() != 0 || b.copiesByDonor[syncD1] != 1 || b.secondJournal != originalJournal {
		t.Fatalf("resume replaced saved fill: %+v, second journal %q", current, b.secondJournal)
	}
	b.stop = nil
	if err := runSync(t.Context(), o, b); !errors.Is(err, ErrSyncQuarantined) {
		t.Fatalf("uncopied name must keep the existing residual verdict: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(o.state, "residual.json"))
	if err != nil {
		t.Fatal(err)
	}
	var residual []syncResidual
	if err := json.Unmarshal(data, &residual); err != nil || len(residual) != 1 || residual[0].Name != second {
		t.Fatalf("residuals = %+v, %v", residual, err)
	}
	issues, err := openSyncIssues(o.state)
	if err != nil || !issues.excluded(second) || issues.excluded(first) || issues.excluded(outside) {
		t.Fatalf("READY exception membership changed: %v", err)
	}
}
