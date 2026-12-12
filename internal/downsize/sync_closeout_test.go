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
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type frozenDonorFixture struct {
	*readyFixture
	mu             sync.Mutex
	proofs         map[string]int
	digests        map[string]int
	changed        map[string]bool
	unknown        map[string]bool
	expireOnDigest string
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
		if !f.unknown[name] {
			out[i] = fmt.Sprintf("%s %s %d %d %t", name, store, from, until, store == syncT && f.changed[name])
		}
	}
	return out, nil
}

func (f *frozenDonorFixture) Digest(ctx context.Context, store string, names []string, from, until int64) (map[string][]syncDigest, error) {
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
		proofs:  map[string]int{},
		digests: map[string]int{},
		changed: map[string]bool{},
		unknown: map[string]bool{},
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
		enabled: true, scope: frozenDonorScope, output: filepath.Join(dir, "seal"), maxRecheck: 4,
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
	stamps, err := closeoutStamps(t.Context(), s, names)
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
	before := closeoutSnapshot(t, o.state)
	err := runFrozenDonorCloseout(t.Context(), o, r, args, f)
	if !errors.Is(err, ErrSyncQuarantined) {
		t.Fatalf("expected READY_EXCEPT, got %v", err)
	}
	if got := slices.Sorted(maps.Keys(f.digests)); !slices.Equal(got, []string{"metric.011", "z.recheck"}) {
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
	if seal.Verdict != "READY_EXCEPT" || seal.Scope != frozenDonorScope || seal.DonorNames != 123 ||
		seal.ExcludedTargetOnly != 2 || seal.CopiedDonorNames != 1 || seal.ValidatedStamps != 122 ||
		seal.ReusedStamps != 120 || len(seal.AcceptedQuarantine) != 1 || seal.AcceptedQuarantine[0].Name != "z.accept" ||
		!slices.Equal(seal.RecheckedNames, []string{"metric.011", "z.recheck"}) ||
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

func TestFrozenDonorCloseoutManifestRefusesChangedEvidence(t *testing.T) {
	for _, file := range []string{"union.tsv", "verification-frontier.bin", "verification-scope.json", "config.json"} {
		t.Run(file, func(t *testing.T) {
			f, o, r, args := makeFrozenDonorFixture(t, false)
			f.unknown["b.copied"] = true
			if err := runFrozenDonorCloseout(t.Context(), o, r, args, f); err == nil || !strings.Contains(err.Error(), "unknown mutation fence") {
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
			f.unknown["b.copied"] = false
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
	if !cmd.closeout.enabled || cmd.closeout.pilot != 100 || cmd.sync.streams != 8 || cmd.ready.noReady ||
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
