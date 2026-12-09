package downsize

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

type readySkipFixture struct {
	readyProofFixture
	changes map[string]int
	digests map[string]int
	before  func(string, int) error
}

func (f *readySkipFixture) Proofs(ctx context.Context, store string, names []string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return f.readyProofFixture.Proofs(ctx, store, names)
}

func (f *readySkipFixture) Digest(ctx context.Context, store string, names []string, from, until int64) (map[string][]syncDigest, error) {
	got, err := f.fakeSync.Digest(ctx, store, names, from, until)
	// Count the data compare, excluding the separate one-day presence probe.
	if err != nil || store != syncT || from >= syncTestNow-25*3600 {
		return got, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, name := range names {
		f.digests[name]++
		if f.before != nil {
			if err := f.before(name, f.digests[name]); err != nil {
				return nil, err
			}
		}
		if remaining := f.changes[name]; remaining != 0 {
			// A new target point changes the whole-metric proof after the digest.
			f.store(syncT).points[name][3600][syncTestNow]++
			if remaining > 0 {
				f.changes[name]--
			}
		}
	}
	return got, nil
}

func newReadySkipFixture(t *testing.T) (*readySkipFixture, syncOptions, syncReadyOptions) {
	t.Helper()
	f, o, r := newReadyFixture(t, 100)
	o.from = []string{syncD1}
	o.noCopy = true
	o.maxRounds = 2
	o.settle = 10 * time.Minute
	return &readySkipFixture{
		readyProofFixture: readyProofFixture{readyFixture: f, proof: &proofFixture{fakeSync: f.fakeSync}},
		changes:           map[string]int{},
		digests:           map[string]int{},
	}, o, r
}

func (f *readySkipFixture) run(ctx context.Context, o syncOptions, r syncReadyOptions) error {
	return runSyncReady(ctx, &o, r, f, func() error { return runSync(ctx, o, f) })
}

func readReadySkipResidual(t *testing.T, state string) []syncResidual {
	t.Helper()
	var got []syncResidual
	if err := readReadyObservationJSON(filepath.Join(state, "residual.json"), &got); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestReadyMutationSkipRetriesOnlySkippedNames(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		hole bool
	}{
		{name: "ready"},
		{name: "keeps_holes", hole: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, o, r := newReadySkipFixture(t)
			f.changes["metric.001"], f.changes["metric.051"] = 1, 1
			o.rescanAll = true
			var want []syncResidual
			if tc.hole {
				const ts = syncTestNow - 5*3600
				delete(f.store(syncT).points["metric.099"][3600], ts)
				want = []syncResidual{{syncHole: syncHole{Name: "metric.099", Source: syncD1, Window: "full", Step: 3600, Points: 1, First: ts, Last: ts}, Reason: "copy_failed"}}
			}
			err := f.run(t.Context(), o, r)
			if tc.hole && !errors.Is(err, ErrSyncNotReady) || !tc.hole && err != nil {
				t.Fatal(err)
			}
			if got := readReadySkipResidual(t, o.state); !reflect.DeepEqual(got, want) {
				t.Fatalf("residual = %+v, want %+v", got, want)
			}
			if !tc.hole && readReadyReport(t, o.state).Verdict != "READY" {
				t.Fatal("expected READY after a stable retry")
			}
			for name, got := range f.digests {
				want := 1
				if name == "metric.001" || name == "metric.051" {
					want = 2
				}
				if got != want {
					t.Errorf("%s digest reads = %d, want %d", name, got, want)
				}
			}
			if len(f.digests) != 100 || len(f.copies) != 0 {
				t.Fatalf("digested %d names, copies=%v", len(f.digests), f.copies)
			}
		})
	}
}

func TestReadyMutationSkipStaysNotReady(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"no_copy", "copy", "unknown_proof"} {
		t.Run(mode, func(t *testing.T) {
			f, o, r := newReadySkipFixture(t)
			const name = "metric.001"
			f.changes[name] = -1
			o.maxRounds = 1
			o.noCopy = mode != "copy"
			reason := mutationProofChanged
			if mode == "unknown_proof" {
				f.proof.unknown = map[string]bool{}
				f.changes[name] = 1
				f.before = func(name string, reads int) error {
					if name == "metric.001" && reads == 2 {
						f.proof.unknown[name] = true
					}
					return nil
				}
				reason = mutationProofUnavailable
			}
			if err := f.run(t.Context(), o, r); !errors.Is(err, ErrSyncNotReady) || !errors.Is(err, ErrSyncResidual) {
				t.Fatalf("expected a blocking residual, got %v", err)
			}
			report := readReadyReport(t, o.state)
			if report.Verdict != "NOT_READY" || report.Quarantined != 0 {
				t.Fatalf("verdict=%s, quarantined=%d", report.Verdict, report.Quarantined)
			}
			want := []syncResidual{{syncHole: syncHole{Name: name}, Reason: "skipped: " + reason}}
			if got := readReadySkipResidual(t, o.state); !reflect.DeepEqual(got, want) {
				t.Fatalf("residual = %+v, want %+v", got, want)
			}
			if f.digests[name] != 3 || f.digests["metric.002"] != 1 {
				t.Fatalf("digest reads for changing and clean names = %d and %d, want 3 and 1", f.digests[name], f.digests["metric.002"])
			}
			if mode == "no_copy" {
				f.changes[name] = 0
				f.digests = map[string]int{}
				if err := f.run(t.Context(), o, r); err != nil {
					t.Fatal(err)
				}
				if want := map[string]int{name: 1}; !reflect.DeepEqual(f.digests, want) {
					t.Fatalf("terminal resume digest reads = %v, want %v", f.digests, want)
				}
			}
		})
	}
}

func TestReadyMutationSkipResumeAfterExtraPass(t *testing.T) {
	t.Parallel()
	t.Run("history", func(t *testing.T) { testReadyMutationSkipResume(t, false) })
	t.Run("windows", func(t *testing.T) { testReadyMutationSkipResume(t, true) })
}

func testReadyMutationSkipResume(t *testing.T, windows bool) {
	t.Helper()
	f, o, r := newReadySkipFixture(t)
	if windows {
		o.fullHistory, o.sampleEvery, o.settle = false, 0, 0
		o.windows = syncRanges{{Name: "closed", From: syncTestNow - 2*86400, Until: syncTestNow - 3600}}
		r.scope, r.period = "windows", nil
	}
	const remaining = "metric.051"
	f.changes["metric.001"], f.changes[remaining] = 1, 2
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.before = func(name string, reads int) error {
		if name == remaining && reads == 3 {
			cancel()
			return context.Canceled
		}
		return nil
	}
	if err := f.run(ctx, o, r); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected interruption entering the last pass, got %v", err)
	}
	f.before = nil
	f.digests = map[string]int{}
	if err := f.run(t.Context(), o, r); err != nil {
		t.Fatal(err)
	}
	if want := map[string]int{remaining: 1}; !reflect.DeepEqual(f.digests, want) {
		t.Fatalf("resume digest reads = %v, want %v", f.digests, want)
	}
	if got := readReadyReport(t, o.state).Verdict; got != "READY" {
		t.Fatalf("resume verdict = %s, want READY", got)
	}
}
