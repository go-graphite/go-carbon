package downsize

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type frozenDonorFixture struct {
	*readyFixture
	mu             sync.Mutex
	proofs         map[string]int
	digests        map[string]int
	changed        map[string]bool
	donorRevision  map[string]int
	targetRevision map[string]int
	targetUnknown  map[string]bool
	unknown        map[string]bool
	expireOnDigest string
	onDigest       func(context.Context, string, []string)
}

func (f *frozenDonorFixture) Proofs(ctx context.Context, store string, names []string) ([]string, error) {
	return f.WindowProofs(ctx, store, names, 0, 0)
}

func (f *frozenDonorFixture) WindowProofs(_ context.Context, store string, names []string, from, until int64) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(names))
	for i, name := range names {
		f.proofs[name]++
		unknown, revision := f.unknown[name], f.donorRevision[name]
		if store == syncT {
			unknown, revision = f.targetUnknown[name], f.targetRevision[name]
		}
		if !unknown {
			out[i] = fmt.Sprintf("%s %s %d %d %t %d", name, store, from, until, store == syncT && f.changed[name], revision)
		}
	}
	return out, nil
}

func (f *frozenDonorFixture) WindowProofsPresence(ctx context.Context, store string, names []string, from, until int64) ([]string, []bool, error) {
	out, err := f.WindowProofs(ctx, store, names, from, until)
	return out, nil, err
}

func (f *frozenDonorFixture) Digest(ctx context.Context, store string, names []string, from, until int64) (map[string][]syncDigest, error) {
	if f.onDigest != nil {
		f.onDigest(ctx, store, names)
	}
	f.mu.Lock()
	for _, name := range names {
		f.digests[name]++
		if name == f.expireOnDigest {
			f.unknown[name] = true
		}
	}
	f.mu.Unlock()
	return f.fakeSync.Digest(ctx, store, names, from, until)
}

func (f *frozenDonorFixture) Copy(context.Context, string, string, []string, string) (syncCopyResult, error) {
	panic("closeout tried to copy points")
}

func closeoutWriteTest(t *testing.T, path, text string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
}

func closeoutReadTest(t *testing.T, path string) []byte {
	t.Helper()
	p, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func makeFrozenDonorFixture(t *testing.T, quarantine bool) (*frozenDonorFixture, syncOptions, syncReadyOptions, syncCloseoutOptions) {
	t.Helper()
	dir := t.TempDir()
	parent := filepath.Join(dir, "parent")
	if err := os.Mkdir(parent, 0700); err != nil {
		t.Fatal(err)
	}
	f := &frozenDonorFixture{
		readyFixture: &readyFixture{
			fakeSync: newFakeSync(),
			starts:   map[string]float64{syncT: float64(syncTestNow - 86400), syncD1: float64(syncTestNow - 2*86400)},
		},
		proofs:         map[string]int{},
		digests:        map[string]int{},
		changed:        map[string]bool{},
		donorRevision:  map[string]int{},
		targetRevision: map[string]int{},
		targetUnknown:  map[string]bool{},
		unknown:        map[string]bool{},
	}
	o := syncOptions{
		to: syncT, from: []string{syncD1}, state: parent, streams: 2, batch: 17,
		fullHistory: true, sampleEvery: 1, includeShort: true, settle: time.Minute,
		now:     func() time.Time { return time.Unix(syncTestNow, 0) },
		windows: syncRanges{{"cutover", syncTestNow - 86400, syncTestNow - 3600}},
	}
	r := syncReadyOptions{
		scope: "full-history", gapsComplete: true, carbonAPI: "http://read.example", metricsPort: 7007,
		period: syncRanges{{"period", o.windows[0].From, o.windows[0].Until}},
	}
	args := syncCloseoutOptions{
		enabled: true, scope: frozenDonorScope, output: filepath.Join(dir, "seal"), maxRecheck: 4, maxMissing: 1000, pilotRechecks: 2000,
		recheck: filepath.Join(dir, "recheck.names"), accept: filepath.Join(dir, "accept.names"),
	}
	var names []string
	catalog := &strings.Builder{}
	add := func(name string, mask, onTarget int) {
		fmt.Fprintf(catalog, "%s\t%x\t%d\n", name, mask, onTarget)
		names = append(names, name)
		for _, store := range o.from {
			if mask != 0 {
				f.put(store, name, []syncArchive{{3600, 240}})
			}
		}
		// Copied names are now present even though discovery marked them missing.
		f.put(o.to, name, []syncArchive{{3600, 240}})
	}
	add("a.target-only", 0, 1)
	add("b.copied", 1, 0)
	for i := range 120 {
		add(fmt.Sprintf("metric.%03d", i), 1, 1)
	}
	add("y.target-only", 0, 1)
	closeoutWriteTest(t, args.recheck, "")
	closeoutWriteTest(t, args.accept, "")
	var residual []string
	if quarantine {
		add("z.accept", 1, 1)
		add("z.recheck", 1, 1)
		residual = []string{"z.accept", "z.recheck"}
		issues := []syncIssue{
			{Name: "z.accept", Reason: "round_limit", Phase: "verify", FirstSeen: o.now(), LastSeen: o.now()},
			{Name: "z.recheck", Reason: "store changed during verification", Phase: "verify", FirstSeen: o.now(), LastSeen: o.now()},
		}
		if err := atomicStateJSON(filepath.Join(parent, "quarantine.json"), issues); err != nil {
			t.Fatal(err)
		}
		closeoutWriteTest(t, args.recheck, "z.recheck\n")
		closeoutWriteTest(t, args.accept, "z.accept\n")
	}
	closeoutWriteTest(t, filepath.Join(parent, "union.tsv"), catalog.String())
	closeoutWriteTest(t, filepath.Join(parent, "command.lock"), "")
	identity, _ := syncIdentity(o)
	dataKey, _ := readyDataScopeKey(o)
	readyKey, _ := readyScopeKey(o, r)
	config := savedSyncConfig{Version: 1, DataScopeKey: dataKey}
	if err := atomicStateJSON(filepath.Join(parent, "config.json"), config); err != nil {
		t.Fatal(err)
	}
	args.configSHA256 = fmt.Sprintf("%x", sha256.Sum256(closeoutReadTest(t, filepath.Join(parent, "config.json"))))
	fence := syncFrontier{}
	fence.scope.Identity, fence.scope.Now, fence.scope.Settle = identity, syncTestNow-2, o.settle
	scopeJSON, _ := json.Marshal(fence.scope)
	fence.key = string(scopeJSON)
	closeoutWriteTest(t, filepath.Join(parent, "verification-scope.json"), fence.key+"\n")
	s := &syncer{o: o, b: f, frontier: &fence}
	stamps, err := closeoutStamps(t.Context(), s, names, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var packed bytes.Buffer
	for i, name := range names {
		var record [32]byte
		if !strings.HasSuffix(name, ".target-only") && !slices.Contains(residual, name) {
			record = fence.record(name, stamps[i])
		}
		packed.Write(record[:])
	}
	closeoutWriteTest(t, filepath.Join(parent, "verification-frontier.bin"), packed.String())
	f.proofs = map[string]int{}
	f.unknown["a.target-only"], f.unknown["y.target-only"], f.unknown["z.accept"] = true, true, true

	var journal bytes.Buffer
	enc := json.NewEncoder(&journal)
	position := &syncPhasePosition{
		Phase: "verify", Round: 4, Complete: true, Done: 2, Total: 2, Options: syncCheckpointOptions(o),
		Summary: syncCheckpointSummary{Discovered: len(names), OnTarget: len(names) - 1, Missing: 1, Copied: 1, Both: len(names) - 3},
	}
	rows := []syncRow{{Kind: "header", Identity: identity}, {Kind: "phase-position", Position: position}}
	if len(residual) > 0 {
		rows = append(rows, syncRow{Kind: "verification-incomplete", Round: 4, SelectionComplete: true, Selected: residual})
	}
	rows = append(rows, syncRow{Kind: "phase-progress", Position: &syncPhasePosition{Phase: "verify", Round: 4, Done: 2, Total: 2}})
	for _, row := range rows {
		if err := enc.Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	closeoutWriteTest(t, filepath.Join(parent, "sync.jsonl"), journal.String())
	processes := map[string]readyProcess{}
	for store, start := range f.starts {
		processes[store] = readyProcess{Start: start, Observed: syncTestNow - 2}
	}
	if err := atomicStateJSON(filepath.Join(parent, "ready-processes.json"), processes); err != nil {
		t.Fatal(err)
	}
	report := readyReport{
		Schema: 1, Scope: r.scope, ScopeKey: readyKey, DataScopeKey: dataKey, Verdict: "NOT_READY", Target: o.to, Sources: o.from,
		Period: r.period, Windows: o.windows, GapLedgerComplete: true, Processes: processes,
		HistoryVerifiedUntil: s.verificationHorizon(), Quarantined: int64(len(residual)),
	}
	if err := atomicStateJSON(filepath.Join(parent, "ready.json"), report); err != nil {
		t.Fatal(err)
	}
	return f, o, r, args
}

func clearCloseoutTestStamp(t *testing.T, parent string, ordinal int) {
	t.Helper()
	path := filepath.Join(parent, "verification-frontier.bin")
	data := closeoutReadTest(t, path)
	clear(data[ordinal*32 : (ordinal+1)*32])
	closeoutWriteTest(t, path, string(data))
}

func closeoutSnapshot(t *testing.T, parent string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(parent)
	if err != nil {
		t.Fatal(err)
	}
	files := map[string]string{}
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			t.Fatal(err)
		}
		files[entry.Name()] = fmt.Sprintf("%s %s %x", info.Mode(), info.ModTime(), sha256.Sum256(closeoutReadTest(t, filepath.Join(parent, entry.Name()))))
	}
	return files
}

func TestFrozenDonorCloseoutPilot(t *testing.T) {
	f, o, r, args := makeFrozenDonorFixture(t, true)
	before := closeoutSnapshot(t, o.state)
	args.pilot = 2
	if err := runFrozenDonorCloseout(t.Context(), o, r, args, f); err != nil {
		t.Fatal(err)
	}
	if got := slices.Sorted(maps.Keys(f.proofs)); !slices.Equal(got, []string{"b.copied", "metric.000"}) {
		t.Fatalf("pilot proof names %v", got)
	}
	if len(f.digests) != 0 || f.fetches.Load() != 0 {
		t.Fatal("pilot read metric points")
	}
	if _, err := os.Stat(args.output); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("pilot touched output: %v", err)
	}
	if !reflect.DeepEqual(before, closeoutSnapshot(t, o.state)) {
		t.Fatal("pilot mutated parent")
	}
}

func TestFrozenDonorCloseoutReuseRecheckAndAccept(t *testing.T) {
	f, o, r, args := makeFrozenDonorFixture(t, true)
	f.changed["metric.011"] = true
	clearCloseoutTestStamp(t, o.state, 14) // metric.012 was absent on both stores in the parent.
	clearCloseoutTestStamp(t, o.state, 15) // metric.013 has points only on the target.
	for _, store := range []string{syncD1, syncT} {
		delete(f.store(store).archives, "metric.012")
		delete(f.store(store).points, "metric.012")
	}
	delete(f.store(syncD1).archives, "metric.013")
	delete(f.store(syncD1).points, "metric.013")
	before := closeoutSnapshot(t, o.state)
	err := runFrozenDonorCloseout(t.Context(), o, r, args, f)
	if !errors.Is(err, ErrSyncQuarantined) {
		t.Fatalf("expected READY_EXCEPT, got %v", err)
	}
	if got := slices.Sorted(maps.Keys(f.digests)); !slices.Equal(got, []string{"metric.011", "metric.012", "metric.013", "z.recheck"}) {
		t.Fatalf("unexpected named rechecks %v", got)
	}
	if f.proofs["a.target-only"] != 0 || f.proofs["y.target-only"] != 0 || f.proofs["z.accept"] != 0 {
		t.Fatal("an excluded name went through the token pass")
	}
	var seal frozenDonorSeal
	if err := json.Unmarshal(closeoutReadTest(t, filepath.Join(args.output, "ready.json")), &seal); err != nil {
		t.Fatal(err)
	}
	frontier := closeoutReadTest(t, filepath.Join(args.output, closeoutFrontierFile))
	manifest := closeoutReadTest(t, filepath.Join(args.output, closeoutManifestFile))
	rechecks := closeoutReadTest(t, filepath.Join(args.output, closeoutRechecksFile))
	if seal.Verdict != "READY_EXCEPT" || seal.Scope != frozenDonorScope || seal.DonorNames != 123 ||
		seal.ExcludedTargetOnly != 2 || seal.CopiedDonorNames != 1 || seal.ValidatedStamps != 122 ||
		seal.ReusedStamps != 118 || len(seal.AcceptedQuarantine) != 1 || seal.AcceptedQuarantine[0].Name != "z.accept" ||
		seal.RecheckedNameCount != 4 || !slices.Equal(seal.RecheckedNames, []string{"metric.011", "metric.012", "metric.013", "z.recheck"}) ||
		seal.RechecksFile != closeoutRechecksFile || seal.RechecksSHA256 != fmt.Sprintf("%x", sha256.Sum256(rechecks)) ||
		seal.FrontierSHA256 != fmt.Sprintf("%x", sha256.Sum256(frontier)) ||
		seal.ManifestSHA256 != fmt.Sprintf("%x", sha256.Sum256(manifest)) {
		t.Fatalf("unexpected seal: %+v", seal)
	}
	if len(frontier) != 122*closeoutRecordBytes || binary.LittleEndian.Uint64(frontier) != 1 ||
		binary.LittleEndian.Uint64(frontier[len(frontier)-closeoutRecordBytes:]) != 124 {
		t.Fatal("sealed frontier lost parent catalog ordinals")
	}
	for i := 0; i < len(frontier); i += closeoutRecordBytes {
		if bytes.Equal(frontier[i+8:i+closeoutRecordBytes], make([]byte, 32)) {
			t.Fatalf("sealed frontier has an empty record at byte %d", i)
		}
	}
	if !reflect.DeepEqual(before, closeoutSnapshot(t, o.state)) {
		t.Fatal("full closeout mutated parent")
	}
}

func TestFrozenDonorCloseoutPilotReasonsAndSampleLimit(t *testing.T) {
	f, o, r, args := makeFrozenDonorFixture(t, false)
	args.pilot, args.pilotRechecks = 6, 2
	f.changed["metric.000"], f.changed["metric.001"] = true, true
	clearCloseoutTestStamp(t, o.state, 4) // metric.002 has a current token and matching data.
	f.unknown["metric.003"] = true
	in, err := loadCloseoutInputs(o, r, args)
	if err != nil {
		t.Fatal(err)
	}
	pass, err := scanCloseoutStamps(t.Context(), o, f, in, args, nil)
	if err != nil {
		t.Fatal(err)
	}
	counts := pass.pilotCounts(in)
	for key, want := range map[string]int64{
		"scope_names": 6, "total_scope_names": 121, "token_names": 5, "unknown_token": 1,
		"reused": 2, "changed_stamp": 2, "no_saved_stamp": 1, "unknown_proof_rechecks": 1,
		"named_rechecks": 4, "estimated_named_rechecks": 81,
	} {
		if got := counts[key]; got != want {
			t.Errorf("%s = %v, want %d", key, got, want)
		}
	}
	err = runFrozenDonorCloseout(t.Context(), o, r, args, f)
	if err != nil {
		t.Fatal(err)
	}
	if got := slices.Sorted(maps.Keys(f.digests)); !slices.Equal(got, []string{"metric.000", "metric.002"}) || f.fetches.Load() != 0 {
		t.Fatalf("pilot did not check both reasons by digest within its cap: %v, %d point reads", got, f.fetches.Load())
	}
	if _, err := os.Stat(args.output); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("pilot touched output: %v", err)
	}
	args.pilotRechecks = 4
	if err := runFrozenDonorCloseout(t.Context(), o, r, args, f); err != nil || f.digests["metric.003"] == 0 {
		t.Fatalf("pilot did not recheck sampled unknown token: %v, digests=%v", err, f.digests)
	}
}

func TestFrozenDonorCloseoutResumesCompletedBatchesDespiteTargetWrites(t *testing.T) {
	f, o, r, args := makeFrozenDonorFixture(t, false)
	o.streams = 1
	args.maxRecheck = o.batch + 2
	for i := range args.maxRecheck {
		f.changed[fmt.Sprintf("metric.%03d", i)] = true
	}
	expired := fmt.Sprintf("metric.%03d", o.batch)
	f.expireOnDigest = expired
	err := runFrozenDonorCloseout(t.Context(), o, r, args, f)
	if !errors.Is(err, ErrSyncNotReady) || !strings.Contains(err.Error(), "expired during named recheck") {
		t.Fatalf("expected second batch refusal, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(args.output, "ready.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial rechecks published a READY: %v", err)
	}
	checkpoint := closeoutReadTest(t, filepath.Join(args.output, closeoutCheckpointFile))
	if bytes.Equal(checkpoint[closeoutRecordBytes+8:2*closeoutRecordBytes], make([]byte, 32)) ||
		!bytes.Equal(checkpoint[(o.batch+1)*closeoutRecordBytes+8:(o.batch+2)*closeoutRecordBytes], make([]byte, 32)) {
		t.Fatal("checkpoint did not distinguish completed and failed batches")
	}
	stable, incomplete := f.digests["metric.000"], f.digests[expired]
	f.expireOnDigest = ""
	delete(f.unknown, expired)
	f.targetRevision["metric.000"]++
	f.donorRevision["metric.001"]++
	if err := runFrozenDonorCloseout(t.Context(), o, r, args, f); !errors.Is(err, ErrSyncNotReady) ||
		!strings.Contains(err.Error(), `donor stamp changed since completed named recheck of "metric.001"`) {
		t.Fatalf("resume reused a changed donor: %v", err)
	}
	delete(f.donorRevision, "metric.001")
	if err := runFrozenDonorCloseout(t.Context(), o, r, args, f); err != nil {
		t.Fatal(err)
	}
	if stable == 0 || f.digests["metric.000"] != stable || f.digests[expired] <= incomplete {
		t.Fatalf("completed work repeated or failed work skipped: %v", f.digests)
	}
	lines := strings.Split(string(closeoutReadTest(t, filepath.Join(args.output, closeoutRechecksFile))), "\n")
	if fields := strings.Split(lines[1], "\t"); fields[1] != "metric.000" || fields[6] != "true" || fields[7] != "covered" {
		t.Fatalf("resumed comparison absent from audit: %s", lines[1])
	}
	for _, name := range []string{closeoutCheckpointFile, closeoutProgressFile} {
		if _, err := os.Stat(filepath.Join(args.output, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("finished checkpoint %s remains: %v", name, err)
		}
	}
}

func TestFrozenDonorCloseoutRecheckStreams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, o, r, args := makeFrozenDonorFixture(t, false)
		in, err := loadCloseoutInputs(o, r, args)
		if err != nil {
			t.Fatal(err)
		}
		o.batch, o.streams = 500, 2
		names := make([]string, 3*o.batch)
		for i := range names {
			name := fmt.Sprintf("batch.%04d", i)
			names[i] = name
			for _, store := range []string{syncD1, syncT} {
				f.put(store, name, []syncArchive{{3600, 240}})
			}
		}
		var stamps syncStampRead
		s := &syncer{o: o, b: f, frontier: &in.frontier}
		if _, err := closeoutStamps(t.Context(), s, names, nil, &stamps); err != nil {
			t.Fatal(err)
		}
		entered := make(chan int, 3)
		release := make(chan struct{})
		var first sync.Map
		f.onDigest = func(_ context.Context, store string, names []string) {
			if store == syncT {
				if _, seen := first.LoadOrStore(names[0], true); !seen {
					entered <- len(names)
					<-release
				}
			}
		}
		done := make(chan error, 1)
		go func() {
			i := 0
			summary := closeoutRecheckSummary{maxMissing: 1000}
			_, err := verifyCloseoutDeltas(t.Context(), o, f, in.frontier, int64(len(names)), 0, func() (closeoutDelta, bool, error) {
				if i == len(names) {
					return closeoutDelta{}, false, nil
				}
				delta := closeoutDelta{closeoutName: closeoutName{names[i], int64(i)}, donor: closeoutDonorToken(stamps.tokens[1][i])}
				i++
				return delta, true, nil
			}, &summary, nil)
			done <- err
		}()
		synctest.Wait()
		if len(entered) != o.streams {
			t.Errorf("%d active batches for %d streams", len(entered), o.streams)
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		close(entered)
		calls := 0
		for size := range entered {
			calls++
			if size != 500 {
				t.Errorf("digest batch has %d names, want 500", size)
			}
		}
		if calls != 3 || f.fetches.Load() != 0 {
			t.Fatalf("digest batches=%d, point reads=%d", calls, f.fetches.Load())
		}
	})
}

func TestFrozenDonorCloseoutManifestRefusesChangedEvidence(t *testing.T) {
	for _, file := range []string{"union.tsv", "verification-frontier.bin", "verification-scope.json", "config.json"} {
		t.Run(file, func(t *testing.T) {
			f, o, r, args := makeFrozenDonorFixture(t, false)
			clearCloseoutTestStamp(t, o.state, 1)
			f.expireOnDigest = "b.copied"
			if err := runFrozenDonorCloseout(t.Context(), o, r, args, f); err == nil || !strings.Contains(err.Error(), "expired during named recheck") {
				t.Fatalf("expected initial attempt to fail after manifest, got %v", err)
			}
			closeoutReadTest(t, filepath.Join(args.output, closeoutManifestFile))
			p := filepath.Join(o.state, file)
			data := closeoutReadTest(t, p)
			switch file {
			case "union.tsv":
				data[0] = 'A'
			case "verification-frontier.bin":
				data[0] ^= 0x80 // target-only ordinal still belongs to the binding
			case "verification-scope.json":
				data = []byte(strings.Replace(string(data), fmt.Sprint(syncTestNow-2), fmt.Sprint(syncTestNow-3), 1))
			case "config.json":
				data = append(data, ' ')
			}
			closeoutWriteTest(t, p, string(data))
			f.expireOnDigest = ""
			delete(f.unknown, "b.copied")
			f.proofs = map[string]int{}
			err := runFrozenDonorCloseout(t.Context(), o, r, args, f)
			if !errors.Is(err, ErrSyncNotReady) || len(f.proofs) != 0 {
				t.Fatalf("changed %s accepted: err=%v proofs=%v", file, err, f.proofs)
			}
			if _, err := os.Stat(filepath.Join(args.output, "ready.json")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("changed input published a seal: %v", err)
			}
		})
	}
}

func TestFrozenDonorCloseoutDeltaLimitAndPolicy(t *testing.T) {
	tests := []struct {
		name, want string
		change     func(*frozenDonorFixture, *syncCloseoutOptions)
	}{
		{"delta limit", "--max-recheck-names=1", func(f *frozenDonorFixture, a *syncCloseoutOptions) {
			a.maxRecheck = 1
			f.changed["b.copied"], f.changed["metric.001"] = true, true
		}},
		{"policy gate", "policy mismatch", func(f *frozenDonorFixture, _ *syncCloseoutOptions) {
			f.policy = func(host, name string, p *readyPolicy) {
				if host == syncT && name == "metric.119" {
					p.XFilesFactor = .3
				}
			}
		}},
		{"process gate", "process start changed", func(f *frozenDonorFixture, _ *syncCloseoutOptions) {
			f.starts[syncT]++
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, o, r, args := makeFrozenDonorFixture(t, false)
			tt.change(f, &args)
			err := runFrozenDonorCloseout(t.Context(), o, r, args, f)
			if !errors.Is(err, ErrSyncNotReady) || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("expected %q refusal, got %v", tt.want, err)
			}
			if len(f.digests) != 0 {
				t.Fatalf("failed gate reopened point verification: %v", f.digests)
			}
			if _, err := os.Stat(filepath.Join(args.output, "ready.json")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("failed gate published a seal: %v", err)
			}
		})
	}
}

func TestFrozenDonorCloseoutREADYAndParentPaths(t *testing.T) {
	f, o, r, args := makeFrozenDonorFixture(t, false)
	originalOutput := args.output
	for _, path := range []string{o.state, filepath.Join(o.state, "child"), filepath.Dir(o.state)} {
		args.output = path
		if err := runFrozenDonorCloseout(t.Context(), o, r, args, f); err == nil || !strings.Contains(err.Error(), "disjoint") {
			t.Fatalf("accepted overlapping output path %q: %v", path, err)
		}
	}
	alias := filepath.Join(filepath.Dir(o.state), "parent-alias")
	if err := os.Symlink(o.state, alias); err != nil {
		t.Fatal(err)
	}
	args.output = filepath.Join(alias, "child")
	if err := runFrozenDonorCloseout(t.Context(), o, r, args, f); err == nil || !strings.Contains(err.Error(), "disjoint") {
		t.Fatalf("accepted symlink into parent: %v", err)
	}
	args.output = originalOutput
	if err := runFrozenDonorCloseout(t.Context(), o, r, args, f); err != nil {
		t.Fatal(err)
	}
	if seal := readReadyReport(t, args.output); seal.Verdict != "READY" || seal.Quarantined != 0 {
		t.Fatalf("unexpected READY report %+v", seal)
	}
}

func TestFrozenDonorCloseoutQuarantineJournalReadOnly(t *testing.T) {
	f, o, r, args := makeFrozenDonorFixture(t, true)
	journal := filepath.Join(o.state, "quarantine.json.jsonl")
	closeoutWriteTest(t, journal, "[{\"name\":")
	before := closeoutSnapshot(t, o.state)
	args.pilot = 2
	err := runFrozenDonorCloseout(t.Context(), o, r, args, f)
	if !errors.Is(err, ErrSyncNotReady) || !strings.Contains(err.Error(), "incomplete final record") {
		t.Fatalf("expected torn parent journal refusal, got %v", err)
	}
	if !reflect.DeepEqual(before, closeoutSnapshot(t, o.state)) {
		t.Fatal("read-only closeout repaired the parent ledger")
	}
}

func TestFrozenDonorCloseoutExpiredDuringNamedRecheck(t *testing.T) {
	f, o, r, args := makeFrozenDonorFixture(t, true)
	f.expireOnDigest = "z.recheck"
	err := runFrozenDonorCloseout(t.Context(), o, r, args, f)
	if !errors.Is(err, ErrSyncNotReady) || !strings.Contains(err.Error(), `expired during named recheck of "z.recheck"`) {
		t.Fatalf("expected expired proof refusal, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(args.output, "ready.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expired proof published a seal: %v", err)
	}
}

func TestFrozenDonorCloseoutUnknownDonorProof(t *testing.T) {
	const name = "metric.005"
	for _, tc := range []struct {
		label, verdict, failure string
		missing                 bool
		maxRecheck, maxMissing  int
	}{
		{label: "covered", verdict: "READY", maxRecheck: 1},
		{label: "missing within cap", verdict: "READY_EXCEPT", missing: true, maxRecheck: 1, maxMissing: 1},
		{label: "missing over cap", missing: true, maxRecheck: 1, failure: "--max-missing-names=0"},
		{label: "exceeds recheck cap", failure: "--max-recheck-names=0"},
	} {
		t.Run(tc.label, func(t *testing.T) {
			f, o, r, args := makeFrozenDonorFixture(t, false)
			f.unknown[name] = true
			args.maxRecheck, args.maxMissing = tc.maxRecheck, tc.maxMissing
			if tc.missing {
				delete(f.store(syncT).points[name][3600], syncTestNow-2*3600)
			}
			err := runFrozenDonorCloseout(t.Context(), o, r, args, f)
			sealFile := filepath.Join(args.output, "ready.json")
			if tc.failure != "" {
				if !errors.Is(err, ErrSyncNotReady) || !strings.Contains(err.Error(), tc.failure) || !strings.Contains(err.Error(), name) {
					t.Fatalf("want named refusal with %s, got %v", tc.failure, err)
				}
				if _, err := os.Stat(sealFile); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("failed recheck published a seal: %v", err)
				}
				return
			}
			if (!tc.missing && err != nil) || (tc.missing && !errors.Is(err, ErrSyncQuarantined)) {
				t.Fatal(err)
			}
			var seal frozenDonorSeal
			if err := json.Unmarshal(closeoutReadTest(t, sealFile), &seal); err != nil {
				t.Fatal(err)
			}
			wantMissing, wantResult := int64(0), "covered"
			if tc.missing {
				wantMissing, wantResult = 1, "missing_donor_points"
			}
			if seal.Verdict != tc.verdict || seal.ValidatedStamps != 120 || seal.UnknownProofRechecks != 1 ||
				seal.RecheckedNameCount != 1 || seal.MissingNameCount != wantMissing ||
				!slices.Equal(seal.RecheckedNames, []string{name}) {
				t.Fatalf("unexpected seal: %+v", seal)
			}
			header, row, _ := strings.Cut(strings.TrimSpace(string(closeoutReadTest(t, filepath.Join(args.output, closeoutRechecksFile)))), "\n")
			fields := strings.Split(row, "\t")
			if !strings.HasSuffix(header, "\tunknown_proof_rechecks") || len(fields) != 11 ||
				fields[1] != name || fields[2] != "-" || fields[7] != wantResult || fields[10] != "true" {
				t.Fatalf("unexpected proof-free audit: %s\n%s", header, row)
			}
		})
	}
}

type closeoutMutationFixture struct {
	*frozenDonorFixture
	beforeRead func(string, []string, int64, int64, bool)
}

func (f closeoutMutationFixture) Digest(ctx context.Context, store string, names []string, from, until int64) (map[string][]syncDigest, error) {
	f.beforeRead(store, names, from, until, false)
	return f.frozenDonorFixture.Digest(ctx, store, names, from, until)
}

func (f closeoutMutationFixture) Fetch(ctx context.Context, store string, names []string, from, until int64) (map[string]syncSeries, error) {
	f.beforeRead(store, names, from, until, true)
	return f.frozenDonorFixture.Fetch(ctx, store, names, from, until)
}

func TestFrozenDonorCloseoutUnknownDonorInputChanges(t *testing.T) {
	for _, points := range []bool{false, true} {
		t.Run(fmt.Sprintf("points=%t", points), func(t *testing.T) {
			f, o, r, args := makeFrozenDonorFixture(t, false)
			const name = "metric.005"
			f.unknown[name] = true
			f.noDigest[syncD1] = points
			window := o.windows[0]
			var reads int
			backend := closeoutMutationFixture{f, func(store string, names []string, from, until int64, fetch bool) {
				if fetch == points && store == syncD1 && from == window.From && until == window.Until && slices.Contains(names, name) {
					reads++
					if reads == 2 {
						f.fakeSync.mu.Lock()
						f.store(syncD1).points[name][3600][syncTestNow-2*3600]++
						f.fakeSync.mu.Unlock()
					}
				}
			}}
			err := runFrozenDonorCloseout(t.Context(), o, r, args, backend)
			if !errors.Is(err, ErrSyncNotReady) || !strings.Contains(err.Error(), "donor comparison input changed") ||
				!strings.Contains(err.Error(), name) || reads != 2 {
				t.Fatalf("donor input change accepted: reads=%d, err=%v", reads, err)
			}
			if _, err := os.Stat(filepath.Join(args.output, "ready.json")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unstable donor published a seal: %v", err)
			}
		})
	}
}

func TestFrozenDonorCloseoutBatchesProofFreeReads(t *testing.T) {
	f, o, r, args := makeFrozenDonorFixture(t, false)
	args.maxRecheck = o.batch
	var replay []string
	for i := range o.batch {
		name := fmt.Sprintf("metric.%03d", i)
		if i%2 == 0 {
			f.unknown[name] = true
			replay = append(replay, name)
		} else {
			f.changed[name] = true
		}
	}
	window := o.windows[0]
	var reads [][]string
	backend := closeoutMutationFixture{f, func(store string, names []string, from, until int64, fetch bool) {
		if !fetch && store == syncD1 && from == window.From && until == window.Until {
			reads = append(reads, slices.Clone(names))
		}
	}}
	if err := runFrozenDonorCloseout(t.Context(), o, r, args, backend); err != nil {
		t.Fatal(err)
	}
	if len(reads) != 2 || len(reads[0]) != o.batch || !slices.Equal(reads[1], replay) {
		t.Fatalf("want one comparison batch and one replay of only unknown-proof names, got %v", reads)
	}
}

func TestFrozenDonorCloseoutResumesProofFreeRecheck(t *testing.T) {
	f, o, r, args := makeFrozenDonorFixture(t, false)
	const unknown = "metric.005"
	o.streams = 1
	args.maxRecheck = o.batch + 1
	for i := 6; i <= 5+o.batch; i++ {
		f.changed[fmt.Sprintf("metric.%03d", i)] = true
	}
	expired := fmt.Sprintf("metric.%03d", 5+o.batch)
	f.unknown[unknown] = true
	f.expireOnDigest = expired
	if err := runFrozenDonorCloseout(t.Context(), o, r, args, f); !errors.Is(err, ErrSyncNotReady) ||
		!strings.Contains(err.Error(), "expired during named recheck") {
		t.Fatalf("expected interruption after proof-free result: %v", err)
	}
	f.expireOnDigest = ""
	delete(f.unknown, expired)
	original := f.store(syncD1).points[unknown][3600][syncTestNow-2*3600]
	f.store(syncD1).points[unknown][3600][syncTestNow-2*3600] = original + 1
	if err := runFrozenDonorCloseout(t.Context(), o, r, args, f); !errors.Is(err, ErrSyncNotReady) ||
		!strings.Contains(err.Error(), "revalidate completed rechecks") || !strings.Contains(err.Error(), unknown) {
		t.Fatalf("resume reused changed donor input: %v", err)
	}
	f.store(syncD1).points[unknown][3600][syncTestNow-2*3600] = original
	if err := runFrozenDonorCloseout(t.Context(), o, r, args, f); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(closeoutReadTest(t, filepath.Join(args.output, closeoutRechecksFile))), "\n")
	if fields := strings.Split(lines[1], "\t"); len(fields) != 11 || fields[1] != unknown ||
		fields[6] != "true" || fields[7] != "covered" || fields[10] != "true" {
		t.Fatalf("resumed proof-free comparison absent from audit: %s", lines[1])
	}
	if _, err := os.Stat(filepath.Join(args.output, closeoutEvidenceFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("published closeout left its evidence checkpoint: %v", err)
	}
}

func TestFrozenDonorCloseoutRejectsUnregisteredLiveProof(t *testing.T) {
	reply := `[
		{"name":"unregistered","mode":"proof-v2","proof":"untracked","found":true,"reason":"unknown mutation path"},
		{"name":"registered","mode":"proof-v2","proof":"tracked","found":true,"reason":"scope registered"},
		{"name":"absent","mode":"proof-v2","proof":"absent","found":false,"reason":"unknown mutation path"}
	]`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte(reply))
	}))
	defer server.Close()
	b := newSyncLiveBackend(syncLiveOptions{requireRegisteredProofs: server.URL})
	defer b.m.client.CloseIdleConnections()
	names := []string{"unregistered", "registered", "absent"}
	for _, host := range []string{server.URL, server.URL + "/"} {
		tokens, absent, err := b.WindowProofsPresence(t.Context(), host, names, 1, 100)
		want := []string{"untracked", "tracked", "absent"}
		if host == server.URL {
			want[0] = ""
		}
		if err != nil || !slices.Equal(tokens, want) || !slices.Equal(absent, []bool{false, false, true}) {
			t.Fatalf("host %s tokens=%v absent=%v err=%v, want %v", host, tokens, absent, err, want)
		}
	}
}

func TestFrozenDonorCloseoutBlocksChangedDonor(t *testing.T) {
	for _, mode := range []string{"during comparison", "saved stamp"} {
		t.Run(mode, func(t *testing.T) {
			f, o, r, args := makeFrozenDonorFixture(t, false)
			const name = "metric.005"
			f.changed[name] = true
			want := "changed or expired during named recheck"
			if mode == "during comparison" {
				f.onDigest = func(_ context.Context, store string, names []string) {
					if store == syncD1 && slices.Contains(names, name) {
						f.mu.Lock()
						f.donorRevision[name]++
						f.mu.Unlock()
					}
				}
			} else {
				in, err := loadCloseoutInputs(o, r, args)
				if err != nil {
					t.Fatal(err)
				}
				var donors []syncProof
				s := &syncer{o: o, b: f, frontier: &in.frontier}
				if _, err := closeoutStamps(t.Context(), s, []string{name}, &donors, nil); err != nil {
					t.Fatal(err)
				}
				journal := filepath.Join(o.state, "sync.jsonl")
				header, rest, _ := bytes.Cut(closeoutReadTest(t, journal), []byte{'\n'})
				row := syncRow{Kind: "verified", Round: 4, LegacyDonorProofs: map[string]string{name: fmt.Sprintf("%x", donors[0])}}
				saved, err := json.Marshal(row)
				if err != nil {
					t.Fatal(err)
				}
				closeoutWriteTest(t, journal, string(header)+"\n"+string(saved)+"\n"+string(rest))
				f.donorRevision[name]++
				want = "differs from its saved donor stamp"
			}
			err := runFrozenDonorCloseout(t.Context(), o, r, args, f)
			if !errors.Is(err, ErrSyncNotReady) || !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), name) {
				t.Fatalf("changed donor accepted: %v", err)
			}
			if _, err := os.Stat(filepath.Join(args.output, "ready.json")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("changed donor published a seal: %v", err)
			}
		})
	}
}

func TestFrozenDonorCloseoutRecordsLiveTargetMutation(t *testing.T) {
	f, o, r, args := makeFrozenDonorFixture(t, false)
	const name = "metric.005"
	f.changed[name] = true
	f.targetUnknown["metric.006"] = true
	f.onDigest = func(_ context.Context, store string, names []string) {
		if store == syncT && slices.Contains(names, name) {
			f.mu.Lock()
			f.targetRevision[name]++
			f.mu.Unlock()
		}
	}
	if err := runFrozenDonorCloseout(t.Context(), o, r, args, f); err != nil {
		t.Fatal(err)
	}
	var seal frozenDonorSeal
	if err := json.Unmarshal(closeoutReadTest(t, filepath.Join(args.output, "ready.json")), &seal); err != nil {
		t.Fatal(err)
	}
	if seal.Verdict != "READY" || seal.TargetTokenChanges != 1 || seal.ChangedSavedStamps != 2 || seal.MissingNameCount != 0 {
		t.Fatalf("unexpected live target seal %+v", seal)
	}
	lines := strings.Split(string(closeoutReadTest(t, filepath.Join(args.output, closeoutRechecksFile))), "\n")
	changed, unknown := strings.Split(lines[1], "\t"), strings.Split(lines[2], "\t")
	if changed[1] != name || len(changed[3]) != 64 || len(changed[4]) != 64 || changed[3] == changed[4] ||
		changed[5] != "true" || changed[7] != "covered" || changed[8] != "0" {
		t.Fatalf("missing live mutation evidence: %q", lines[1])
	}
	if unknown[1] != "metric.006" || unknown[3] != "-" || unknown[4] != "-" || unknown[7] != "covered" {
		t.Fatalf("missing unknown target evidence: %q", lines[2])
	}
}

func TestFrozenDonorCloseoutMissingNameLimit(t *testing.T) {
	for _, limit := range []int{1, 2} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			f, o, r, args := makeFrozenDonorFixture(t, true)
			args.maxMissing = limit
			for _, name := range []string{"metric.005", "metric.006"} {
				f.changed[name] = true
				delete(f.store(syncT).points[name][3600], syncTestNow-2*3600)
			}
			// A target name with no serving index is also a named exception
			// when the donor still has points.
			delete(f.store(syncT).archives, "metric.006")
			delete(f.store(syncT).points, "metric.006")
			err := runFrozenDonorCloseout(t.Context(), o, r, args, f)
			if limit == 1 {
				if !errors.Is(err, ErrSyncNotReady) || !strings.Contains(err.Error(), "--max-missing-names=1") {
					t.Fatalf("expected missing-name limit refusal, got %v", err)
				}
				if _, err := os.Stat(filepath.Join(args.output, "ready.json")); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("missing-name limit published a seal: %v", err)
				}
				return
			}
			if !errors.Is(err, ErrSyncQuarantined) {
				t.Fatalf("expected READY_EXCEPT, got %v", err)
			}
			var seal frozenDonorSeal
			if err := json.Unmarshal(closeoutReadTest(t, filepath.Join(args.output, "ready.json")), &seal); err != nil {
				t.Fatal(err)
			}
			if seal.Verdict != "READY_EXCEPT" || seal.MissingNameCount != 2 ||
				len(seal.MissingNames) != 2 || seal.MissingNames[0].Name != "metric.005" ||
				seal.MissingNames[1].Name != "metric.006" || seal.Quarantined != 3 {
				t.Fatalf("incorrect named exception seal: %+v", seal)
			}
			audit := string(closeoutReadTest(t, filepath.Join(args.output, closeoutRechecksFile)))
			if strings.Count(audit, "\tmissing_donor_points\t") != 2 || f.fetches.Load() == 0 {
				t.Fatalf("missing point fallback evidence: %s", audit)
			}
		})
	}
}

func TestFrozenDonorCloseoutCLI(t *testing.T) {
	parent := filepath.Join(t.TempDir(), "parent")
	base, err := parseSyncCommand([]string{
		"--state", parent, "--to", syncT, "--source", syncD1, "--ready",
		"--gap-ledger-complete", "--carbonapi-url", "http://read.example",
		"--window", "cutover:100:200", "--period", "100:200", "--include-short-retention",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := base.saveConfig(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(parent, "config.json")
	before := closeoutReadTest(t, path)
	args := []string{
		"--resume", parent, "--closeout-only", "--closeout-scope=frozen-donor",
		"--output-state", filepath.Join(filepath.Dir(parent), "seal"), "--recheck-quarantine", "recheck.names",
		"--accept-quarantine", "accept.names", "--max-recheck-names=1000", "--streams=8", "--pilot-names=100",
	}
	cmd, err := parseSyncCommand(args)
	if err != nil {
		t.Fatal(err)
	}
	if !cmd.closeout.enabled || cmd.closeout.pilot != 100 || cmd.closeout.pilotRechecks != 2000 || cmd.closeout.maxMissing != 1000 || cmd.sync.streams != 8 || cmd.ready.noReady ||
		cmd.sync.state != parent || cmd.sync.windows.String() != "cutover:100:200" ||
		cmd.closeout.configSHA256 != fmt.Sprintf("%x", sha256.Sum256(before)) {
		t.Fatalf("closeout configuration: %+v", cmd)
	}
	if _, err := parseSyncCommand(append(args, "--window", "100:201")); err == nil || !strings.Contains(err.Error(), "fixed parent inputs") {
		t.Fatalf("scope override accepted: %v", err)
	}
	if _, err := parseSyncCommand([]string{"--resume", parent, "--pilot-names=100"}); err == nil || !strings.Contains(err.Error(), "requires --closeout-only") {
		t.Fatalf("pilot flag entered normal resume: %v", err)
	}
	cmd, err = parseSyncCommand(append(args, "--pilot-rechecks=0"))
	if err != nil || cmd.closeout.pilotRechecks != 0 {
		t.Fatalf("pilot recheck cap override: %v", err)
	}
	if _, err := parseSyncCommand(append(args, "--pilot-rechecks=-1")); err == nil || !strings.Contains(err.Error(), "nonnegative") {
		t.Fatalf("negative pilot cap accepted: %v", err)
	}
	if _, err := parseSyncCommand(append(args, "--max-missing-names=-1")); err == nil || !strings.Contains(err.Error(), "nonnegative") {
		t.Fatalf("negative missing-name limit accepted: %v", err)
	}
	if _, err := parseSyncCommand(append(args[:len(args)-1], "--pilot-rechecks=1")); err == nil || !strings.Contains(err.Error(), "requires --pilot-names") {
		t.Fatalf("pilot recheck cap accepted outside a pilot: %v", err)
	}
	if !bytes.Equal(before, closeoutReadTest(t, path)) {
		t.Fatal("closeout parsing wrote parent config")
	}
}

func TestFrozenDonorCloseoutPersistedParentBinding(t *testing.T) {
	dir := t.TempDir()
	parent := filepath.Join(dir, "ready")
	blockPath := filepath.Join(dir, "block.json")
	block := syncBlock{
		Target: "http://target.example:4242", Donors: []string{"http://donor.example:4242"},
		Period:            syncRange{"cutover", syncTestNow - 86400, syncTestNow - 3600},
		GapLedgerComplete: true, CarbonAPIURL: "http://read.example", State: parent,
	}
	if err := atomicStateJSON(blockPath, block); err != nil {
		t.Fatal(err)
	}
	cmd, err := parseSyncCommand([]string{
		"--block", blockPath, "--ready", "--no-release-proofs", "--jwt-secret", filepath.Join(dir, "test-secret"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.saveConfig(); err != nil {
		t.Fatal(err)
	}

	identity, err := syncIdentity(cmd.sync)
	if err != nil {
		t.Fatal(err)
	}
	readyKey, err := readyScopeKey(cmd.sync, cmd.ready)
	if err != nil {
		t.Fatal(err)
	}
	fence := syncFrontier{}
	fence.scope.Identity, fence.scope.Now, fence.scope.Settle = identity, syncTestNow-2, cmd.sync.settle
	processes := map[string]readyProcess{}
	for _, store := range append([]string{cmd.sync.to}, cmd.sync.from...) {
		processes[store] = readyProcess{Start: float64(syncTestNow - 3600), Observed: syncTestNow - 2}
	}
	report := readyReport{
		Schema: 1, Scope: cmd.ready.scope, ScopeKey: readyKey, DataScopeKey: cmd.config.DataScopeKey,
		Verdict: "NOT_READY", Target: cmd.sync.to, Sources: cmd.sync.from, Processes: processes,
		Period: cmd.ready.period, Windows: cmd.sync.windows, GapLedgerComplete: true,
		HistoryVerifiedUntil: fence.scope.Now - int64(fence.scope.Settle.Seconds()),
	}
	// A header alone lets the test reach the terminal journal check after binding.
	for name, value := range map[string]any{
		"verification-scope.json": fence.scope,
		"ready-processes.json":    processes,
		"ready.json":              report,
		"sync.jsonl":              syncRow{Kind: "header", Identity: identity},
	} {
		if err := atomicStateJSON(filepath.Join(parent, name), value); err != nil {
			t.Fatal(err)
		}
	}
	closeoutWriteTest(t, filepath.Join(parent, "union.tsv"), "")
	closeoutWriteTest(t, filepath.Join(parent, "verification-frontier.bin"), "")
	args := []string{
		"--resume", parent, "--closeout-only", "--closeout-scope=frozen-donor",
		"--output-state", filepath.Join(dir, "seal"), "--recheck-quarantine", filepath.Join(dir, "recheck.names"),
		"--accept-quarantine", filepath.Join(dir, "accept.names"), "--max-recheck-names=1000", "--streams=8",
	}
	load := func(t *testing.T) error {
		t.Helper()
		resumed, err := parseSyncCommand(args)
		if err != nil {
			t.Fatal(err)
		}
		resumed.sync.now = func() time.Time { return time.Unix(syncTestNow, 0) }
		_, err = loadCloseoutInputs(resumed.sync, resumed.ready, resumed.closeout)
		return err
	}
	err = load(t)
	if err == nil || err.Error() != "parent lacks an exact completed verification phase receipt" {
		t.Fatalf("want saved metadata to pass parent binding and reach the missing journal tail, got %v", err)
	}

	saved := cmd.config
	saved.DataScopeKey = strings.Repeat("0", sha256.Size*2)
	if err := atomicStateJSON(filepath.Join(parent, "config.json"), saved); err != nil {
		t.Fatal(err)
	}
	err = load(t)
	if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("parent config.json data_scope_key is %q", saved.DataScopeKey)) {
		t.Fatalf("want altered saved data_scope_key refused, got %v", err)
	}
}

func TestFrozenDonorCloseoutDonorStampsReadLongJournalRows(t *testing.T) {
	dir := t.TempDir()
	stampA, stampB := syncProof{1}, syncProof{2}
	verified := func(round int, name string, stamp syncProof) string {
		row, err := json.Marshal(syncRow{Kind: "verified", Round: round, LegacyDonorProofs: map[string]string{name: fmt.Sprintf("%x", stamp)}})
		if err != nil {
			t.Fatal(err)
		}
		return string(row)
	}
	// A verified_holes row longer than the reader buffer.
	long := `{"invalidation_reason":"verified_holes","selected":["` + strings.Repeat("a", 3<<20) + `"]}`
	journal := `{"kind":"header"}` + "\n" + long + "\n" + verified(2, "metric.a", stampA) + "\n" +
		verified(9, "metric.late", stampA) + "\n" + verified(3, "metric.b", stampB) // no final newline
	if err := os.WriteFile(filepath.Join(dir, "sync.jsonl"), []byte(journal), 0o600); err != nil {
		t.Fatal(err)
	}
	stamps, err := loadCloseoutDonorStamps(t.Context(), dir, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer stamps.close()
	for name, stamp := range map[string]syncProof{"metric.a": stampA, "metric.b": stampB, "metric.late": stampB} {
		if err := stamps.check(name, stamp); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if err := stamps.check("metric.a", stampB); !errors.Is(err, ErrSyncNotReady) {
		t.Fatalf("changed donor stamp accepted: %v", err)
	}
}
