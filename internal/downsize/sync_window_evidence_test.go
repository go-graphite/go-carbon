package downsize

import (
	"context"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/buckyd"
)

type windowEvidenceFixture struct {
	*retrySelectionBackend
	pendingPolls, calls int
	transient           bool
}

func (b *windowEvidenceFixture) ExpirationEvidence(_ context.Context, _ string, names []string, _ bool) (map[string]buckyd.ExpirationEvidence, error) {
	b.calls++
	if b.transient && b.calls == 1 {
		return nil, errors.New("temporary evidence failure")
	}
	out := map[string]buckyd.ExpirationEvidence{}
	for _, n := range names {
		out[n] = buckyd.ExpirationEvidence{Pending: b.calls <= b.pendingPolls, Latest: syncTestNow}
	}
	return out, nil
}
func (b *windowEvidenceFixture) SumDigest(ctx context.Context, source string, names []string, _, from, until int64) (map[string][]syncDigest, error) {
	return b.fakeSync.Digest(ctx, source, names, from, until)
}
func TestWindowEvidenceRetry(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"hole", "empty", "pending", "transient", "peer hole"} {
		t.Run(mode, func(t *testing.T) {
			f := newFakeSync()
			b := &windowEvidenceFixture{retrySelectionBackend: &retrySelectionBackend{f, true}}
			w := syncRange{From: syncTestNow - 600, Until: syncTestNow - 120}
			for _, source := range []string{syncD1, syncD2} {
				f.store(source).archives["metric"] = []syncArchive{{Step: 60, Points: 10000}}
				f.store(source).points["metric"] = map[int64]map[int64]float64{60: {w.From - 60: 42}}
			}
			if mode == "hole" {
				f.store(syncD1).points["metric"][60][w.From] = 17
			}
			if mode == "peer hole" {
				f.store(syncD2).points["metric"][60][w.From] = 19
			}
			if mode == "pending" {
				b.pendingPolls = 2
			}
			b.transient = mode == "transient"
			state := unsyncedStateDir(t)
			j, err := openSyncJournal(filepath.Join(state, "sync.jsonl"), "window-evidence")
			if err != nil {
				t.Fatal(err)
			}
			defer j.close()
			if err = j.append(syncRow{Kind: "window-selected", Round: 1, Source: syncD1, Skipped: []syncSkip{{"metric", syncWindowSelectionReason}}, SelectionComplete: true}); err != nil {
				t.Fatal(err)
			}
			s := &syncer{o: syncOptions{to: syncT, from: []string{syncD1, syncD2}, state: state, windows: syncRanges{w}, includeShort: true, now: func() time.Time { return time.Unix(syncTestNow, 0) }}, b: b, j: j, forbid: map[string]bool{}}
			if err = s.retryWindowSelections(context.Background()); err != nil {
				t.Fatal(err)
			}
			if mode == "pending" || mode == "transient" {
				if len(s.sum.residual) != 1 {
					t.Fatal("uncertain evidence retired", s.sum.residual)
				}
				if err = s.retryWindowSelections(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			if len(s.sum.residual) != 0 {
				t.Fatal("window evidence failed to resolve", s.sum.residual)
			}
			if mode == "hole" && len(f.copies) != 1 {
				t.Fatal("positive source never copied", f.copies)
			}
			if mode != "hole" && len(f.copies) != 0 {
				t.Fatal("copied empty source", f.copies)
			}
			rows := j.find(func(r syncRow) bool { return r.Kind == "window-resolved" })
			if len(rows) != 1 {
				t.Fatal(rows)
			}
			expected := false
			for _, r := range rows[0].Resolved {
				expected = expected || r.Reason == "expected_absent_source_window"
			}
			if expected != (mode != "hole" && mode != "peer hole") {
				t.Fatal("all-donor absence classification", rows)
			}
			before := b.calls
			if err = s.retryWindowSelections(context.Background()); err != nil {
				t.Fatal(err)
			}
			if b.calls != before {
				t.Fatal("resolved work re-read")
			}
		})
	}
}

func TestWindowTerminalReResolution(t *testing.T) {
	t.Parallel()
	for _, allow := range []bool{false, true} {
		t.Run(map[bool]string{false: "default fails", true: "explicit retry"}[allow], func(t *testing.T) {
			f := newFakeSync()
			f.put(syncD1, "pending", syncTestSchema)
			state := unsyncedStateDir(t)
			j, err := openSyncJournal(filepath.Join(state, "sync.jsonl"), "terminal-retry")
			if err != nil {
				t.Fatal(err)
			}
			defer j.close()
			if err = j.append(syncRow{Kind: "window-selected", Round: 1, Source: syncD1, Skipped: []syncSkip{{"pending", syncWindowSelectionReason}}, SelectionComplete: true}); err != nil {
				t.Fatal(err)
			}
			if err = j.append(syncRow{Kind: "window-retry-terminal", Holes: []syncHole{{Name: "pending", Source: syncD1}}}); err != nil {
				t.Fatal(err)
			}
			s := &syncer{o: syncOptions{retryWindowSelections: allow, to: syncT, from: []string{syncD1}, state: state, windows: syncRanges{{From: syncTestNow - 600, Until: syncTestNow - 120}}, includeShort: true, now: func() time.Time { return time.Unix(syncTestNow, 0) }}, b: f, j: j, forbid: map[string]bool{}}
			err = s.waitWindowSelections(context.Background())
			if !allow {
				if !errors.Is(err, ErrSyncResidual) || len(f.copies) != 0 {
					t.Fatal(err, f.copies)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			s.o.retryWindowSelections = false
			if err = s.savedWindowSelectionFailure(); err != nil {
				t.Fatal("resolved terminal row blocked resume", err)
			}
			before := len(f.copies)
			if err = s.waitWindowSelections(context.Background()); err != nil || len(f.copies) != before {
				t.Fatal("done work repeated", err)
			}
			if len(j.find(func(r syncRow) bool { return r.Kind == "window-retry-terminal" })) != 1 {
				t.Fatal("terminal evidence erased")
			}
		})
	}
}

func TestWindowRetryLivePendingPositiveCopiesCommittedBits(t *testing.T) {
	t.Parallel()
	source, target := nativeControllerStore(t), nativeControllerStore(t)
	addPoints(t, source, "live.hole", 1)
	source.SetNativePendingCheck(func(string) bool { return true })
	svc, err := buckyd.New(buckyd.Config{TmpDir: t.TempDir(), MaxTransfers: 2, MaxBodyBytes: 1 << 20}, source)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Stop()
	svc.SetExpirationPolicy(func(string) (string, time.Duration, bool) { return "p", time.Hour, true })
	svc.SetTransferFlush(func(context.Context, []string) error { return nil })
	donor := httptest.NewServer(svc.Handler())
	defer donor.Close()
	dst := httptest.NewServer(nativeControllerService(t, target))
	defer dst.Close()
	state := unsyncedStateDir(t)
	j, err := openSyncJournal(filepath.Join(state, "sync.jsonl"), "live-positive")
	if err != nil {
		t.Fatal(err)
	}
	defer j.close()
	if err = j.append(syncRow{Kind: "window-selected", Round: 1, Source: donor.URL, Skipped: []syncSkip{{"live.hole", syncWindowSelectionReason}}, SelectionComplete: true}); err != nil {
		t.Fatal(err)
	}
	s := &syncer{o: syncOptions{to: dst.URL, from: []string{donor.URL}, state: state, windows: syncRanges{{From: testMetricNow - 30, Until: testMetricNow}}, includeShort: true, now: func() time.Time { return time.Unix(testMetricNow, 0) }}, b: newSyncLiveBackend(syncLiveOptions{copyAttempts: 1}), j: j, forbid: map[string]bool{}}
	if err = s.retryWindowSelections(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(s.sum.residual) != 0 || s.sum.Copied != 1 {
		t.Fatal("positive committed history not copied", s.sum)
	}
	want, err := source.Snapshot(context.Background(), "live.hole")
	if err != nil {
		t.Fatal(err)
	}
	got, err := target.Snapshot(context.Background(), "live.hole")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(want.Archives, got.Archives) {
		t.Fatal("copy changed point bits", want.Archives, got.Archives)
	}
}

type loadedWindowDonor struct {
	*fakeSync
	now   *time.Time
	calls int
}

func (b *loadedWindowDonor) WindowPresence(ctx context.Context, source string, names []string, w syncRange) (map[string][]syncDigest, error) {
	b.calls++
	*b.now = b.now.Add(3 * time.Minute)
	if b.calls < 3 {
		return map[string][]syncDigest{"pending": {{Hash: syncWindowUnresolved}}}, nil
	}
	return b.Digest(ctx, source, names, w.From, w.Until)
}
func TestWindowSelectionWaitLoadedDonor(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newFakeSync()
		f.put(syncD1, "pending", syncTestSchema)
		now := time.Unix(syncTestNow, 0)
		b := &loadedWindowDonor{fakeSync: f, now: &now}
		state := unsyncedStateDir(t)
		j, err := openSyncJournal(filepath.Join(state, "sync.jsonl"), "loaded-donor")
		if err != nil {
			t.Fatal(err)
		}
		defer j.close()
		if err = j.append(syncRow{Kind: "window-selected", Round: 1, Source: syncD1, Skipped: []syncSkip{{"pending", syncWindowSelectionReason}}, SelectionComplete: true}); err != nil {
			t.Fatal(err)
		}
		s := &syncer{o: syncOptions{to: syncT, from: []string{syncD1}, state: state, windows: syncRanges{{From: syncTestNow - 600, Until: syncTestNow - 120}}, includeShort: true, now: func() time.Time { return now }}, b: b, j: j, forbid: map[string]bool{}}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err = s.waitWindowSelections(ctx); err != nil {
			t.Fatal("loaded donor terminated before resolving", err)
		}
		if b.calls != 3 || len(s.sum.residual) != 0 {
			t.Fatal(b.calls, s.sum.residual)
		}
	})
}

type peerPendingWindowFixture struct {
	*windowEvidenceFixture
	flushed map[string]bool
}

func (b *peerPendingWindowFixture) ExpirationEvidence(_ context.Context, source string, names []string, _ bool) (map[string]buckyd.ExpirationEvidence, error) {
	out := map[string]buckyd.ExpirationEvidence{}
	for _, n := range names {
		out[n] = buckyd.ExpirationEvidence{Pending: !b.flushed[source]}
	}
	return out, nil
}
func (b *peerPendingWindowFixture) prepareWindowSelection(ctx context.Context, source string, _ []string) error {
	b.flushed[source] = true
	return ctx.Err()
}
func TestWindowEvidenceRefreshesPendingPeers(t *testing.T) {
	t.Parallel()
	f := newFakeSync()
	b := &peerPendingWindowFixture{windowEvidenceFixture: &windowEvidenceFixture{retrySelectionBackend: &retrySelectionBackend{f, true}}, flushed: map[string]bool{syncD1: true}}
	s := &syncer{o: syncOptions{now: func() time.Time { return time.Unix(syncTestNow, 0) }, from: []string{syncD1, syncD2}, windows: syncRanges{{From: syncTestNow - 600, Until: syncTestNow - 120}}}, b: b}
	got, err := s.resolveWindowEvidence(context.Background(), syncD1, []string{"empty"})
	if err != nil || !got["empty"].expected || !b.flushed[syncD2] {
		t.Fatalf("pending peer was never refreshed: %+v %v %v", got, err, b.flushed)
	}
}
