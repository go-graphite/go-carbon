package downsize

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
)

const closeoutManifestFile = "closeout-manifest.json"
const closeoutFrontierFile = "closeout-frontier.bin"

type closeoutManifest struct {
	Schema             int               `json:"schema"`
	Scope              string            `json:"scope"`
	Parent             string            `json:"parent"`
	ParentIdentity     string            `json:"parent_identity"`
	ParentREADYInputs  string            `json:"parent_ready_scope_key"`
	Files              map[string]string `json:"parent_sha256"`
	CatalogRows        int64             `json:"catalog_rows"`
	ExcludedTargetOnly int64             `json:"excluded_target_only"`
	CopiedDonorNames   int64             `json:"copied_donor_names"`
	VerificationRound  int               `json:"verification_round"`
	FrontierLayout     string            `json:"frontier_layout"`
	ProofIntervals     syncRanges        `json:"proof_intervals"`
	ParityPeriod       syncRanges        `json:"parity_period"`
	HistoryUntil       int64             `json:"history_until"`
	RecheckSHA256      string            `json:"recheck_quarantine_sha256"`
	AcceptSHA256       string            `json:"accept_quarantine_sha256"`
	MaxRecheckNames    int               `json:"max_recheck_names"`
	MaxMissingNames    int               `json:"max_missing_names"`
}

type closeoutInputs struct {
	parent                      string
	files                       map[string]os.FileInfo
	report                      readyReport
	processes                   map[string]readyProcess
	frontier                    syncFrontier
	donorStamps                 *closeoutDonorStamps
	position                    syncPhasePosition
	recheck, accept             map[string]syncIssue
	recheckSHA256, acceptSHA256 string
}

func loadCloseoutInputs(o syncOptions, r syncReadyOptions, args syncCloseoutOptions) (closeoutInputs, error) {
	in := closeoutInputs{parent: o.state, files: map[string]os.FileInfo{}}
	for _, name := range []string{"config.json", "sync.jsonl", "union.tsv", "verification-scope.json", "verification-frontier.bin", "ready.json", "ready-processes.json"} {
		if err := in.capture(name, false); err != nil {
			return in, err
		}
	}
	for _, name := range []string{"quarantine.json", "quarantine.json.jsonl", "policy-skipped.json", "policy-skipped.json.jsonl", "ready-recovery.json"} {
		if err := in.capture(name, true); err != nil {
			return in, err
		}
	}
	if in.files["ready-recovery.json"] != nil {
		return in, errors.New("parent has pending READY restart recovery")
	}
	configBytes, err := os.ReadFile(filepath.Join(o.state, "config.json"))
	if err != nil {
		return in, err
	}
	if fmt.Sprintf("%x", sha256.Sum256(configBytes)) != args.configSHA256 {
		return in, errors.New("parent config changed after it was loaded")
	}
	// Resume rebuilds the command configuration from flags. Bind to the
	// persisted config (including its data scope key) from the same bytes
	// whose hash matched the config loaded by the parser.
	var config savedSyncConfig
	if err := json.Unmarshal(configBytes, &config); err != nil {
		return in, fmt.Errorf("read parent config: %w", err)
	}
	for _, flag := range []string{"block", "names"} {
		if path := config.Flags[flag]; path != "" {
			expected := "config-" + flag
			if filepath.Clean(path) != filepath.Join(o.state, expected) {
				return in, fmt.Errorf("saved --%s input is outside the frozen parent", flag)
			}
			if err := in.capture(expected, false); err != nil {
				return in, err
			}
		}
	}

	identity, err := syncIdentity(o)
	if err != nil {
		return in, err
	}
	if err := readReadyObservationJSON(filepath.Join(o.state, "verification-scope.json"), &in.frontier.scope); err != nil {
		return in, fmt.Errorf("read original verification scope: %w", err)
	}
	scope := in.frontier.scope
	horizon := scope.Now - int64(scope.Settle.Seconds())
	if scope.Identity != identity || scope.Settle != o.settle || scope.Now > o.now().Unix() || horizon <= 1 {
		return in, errors.New("parent verification scope identity, settle or horizon changed")
	}
	for _, w := range append(append(syncRanges(nil), o.windows...), r.period...) {
		if w.From < 1 || w.Until <= w.From || w.Until > horizon {
			return in, fmt.Errorf("parent interval %s [%d,%d) falls outside the frozen proof horizon %d", w.Name, w.From, w.Until, horizon)
		}
	}
	data, err := json.Marshal(scope)
	if err != nil {
		return in, err
	}
	in.frontier.key = string(data)

	if err := readReadyReportJSON(filepath.Join(o.state, "ready.json"), &in.report); err != nil {
		return in, err
	}
	dataScopeKey, err := readyDataScopeKey(o)
	if err != nil {
		return in, err
	}
	readyKey, err := readyScopeKey(o, r)
	if err != nil {
		return in, err
	}
	p := in.report
	switch {
	case p.Schema != 1:
		return in, fmt.Errorf("parent ready.json schema is %d, want 1", p.Schema)
	case p.DataScopeKey != dataScopeKey:
		return in, fmt.Errorf("parent ready.json data_scope_key is %q, want %q", p.DataScopeKey, dataScopeKey)
	case config.DataScopeKey != dataScopeKey:
		return in, fmt.Errorf("parent config.json data_scope_key is %q, want %q", config.DataScopeKey, dataScopeKey)
	case p.ScopeKey != readyKey:
		return in, fmt.Errorf("parent ready.json scope_key is %q, want %q", p.ScopeKey, readyKey)
	case p.Scope != "full-history":
		return in, fmt.Errorf("parent ready.json scope is %q, want full-history", p.Scope)
	case p.HistoryVerifiedUntil != horizon:
		return in, fmt.Errorf("parent ready.json history_verified_until is %d, want %d", p.HistoryVerifiedUntil, horizon)
	case !p.GapLedgerComplete:
		return in, errors.New("parent ready.json gap ledger is incomplete")
	case !reflect.DeepEqual(p.Windows, o.windows):
		return in, errors.New("parent ready.json windows differ from the verification scope")
	case !reflect.DeepEqual(p.Period, r.period):
		return in, errors.New("parent ready.json period differs from the verification scope")
	}
	if len(p.Restarts) != 0 || p.PendingRecovery != "" || len(p.PendingWindows) != 0 || len(p.PendingSelections) != 0 ||
		p.ProofState != "" && filepath.Clean(p.ProofState) != o.state {
		return in, errors.New("parent has a recovery, pending selection or independent READY proof")
	}
	if err := readReadyObservationJSON(filepath.Join(o.state, "ready-processes.json"), &in.processes); err != nil {
		return in, fmt.Errorf("read original process fence: %w", err)
	}
	if len(in.processes) != len(o.from)+1 || len(p.Processes) != len(in.processes) {
		return in, errors.New("parent is missing an original or closing process fence")
	}
	for _, store := range append([]string{o.to}, o.from...) {
		prev, final := in.processes[store], p.Processes[store]
		if !(prev.Start > 0 && prev.Start <= float64(prev.Observed+1)) || prev.Observed <= 0 ||
			final.Start != prev.Start || final.Observed < prev.Observed || final.Observed > o.now().Unix() {
			return in, fmt.Errorf("parent process fence for %s is unknown or changed", store)
		}
	}
	issues, err := loadSyncIssues(o.state, false)
	if err != nil {
		return in, err
	}
	q, skipped := issues.counts()
	if q != p.Quarantined || skipped != 0 || p.PolicySkipped != 0 {
		return in, errors.New("parent quarantine disagrees with READY or has unproven policy exclusions")
	}
	in.position, err = closeoutTerminal(o, identity, issues.quarantined)
	if err != nil {
		return in, err
	}
	summary := in.position.Summary
	if summary.Discovered <= 0 || int64(summary.Discovered) > math.MaxInt64/closeoutResultBytes ||
		summary.OnTarget < summary.Both || summary.Both < 0 || summary.Copied < 0 ||
		summary.Both+summary.Copied <= 0 || summary.Discovered-summary.OnTarget != summary.Missing ||
		summary.Missing != summary.Copied || summary.CopyFailed != 0 || summary.NotOwned != 0 || summary.Short != 0 {
		return in, errors.New("parent verification has inconsistent discovery counts or unresolved copy/policy evidence")
	}
	if in.files["verification-frontier.bin"].Size() != int64(summary.Discovered)*32 {
		return in, errors.New("parent verification frontier extent disagrees with catalog ordinals")
	}
	in.recheck, in.recheckSHA256, err = readCloseoutNames(args.recheck, issues.quarantined)
	if err != nil {
		return in, fmt.Errorf("--recheck-quarantine: %w", err)
	}
	in.accept, in.acceptSHA256, err = readCloseoutNames(args.accept, issues.quarantined)
	if err != nil {
		return in, fmt.Errorf("--accept-quarantine: %w", err)
	}
	for name := range issues.quarantined {
		_, recheck := in.recheck[name]
		_, accept := in.accept[name]
		if recheck == accept {
			return in, fmt.Errorf("quarantined name %q requires exactly one recheck or accept disposition", name)
		}
	}
	if len(in.recheck) > args.maxRecheck {
		return in, fmt.Errorf("%d requested quarantine rechecks exceed --max-recheck-names=%d", len(in.recheck), args.maxRecheck)
	}
	return in, in.checkUnchanged()
}

// Read the authoritative append journal through a bounded tail. The terminal
// phase receipt is only a traversal/count check. Every clean name still needs
// an authenticated saved stamp or an explicit, stable recheck.
func closeoutTerminal(o syncOptions, identity string, quarantine map[string]syncIssue) (syncPhasePosition, error) {
	var position syncPhasePosition
	f, err := os.Open(filepath.Join(o.state, "sync.jsonl"))
	if err != nil {
		return position, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return position, err
	}
	var header syncRow
	if err := json.NewDecoder(io.NewSectionReader(f, 0, 64<<10)).Decode(&header); err != nil {
		return position, err
	}
	if header.Kind != "header" || header.Identity != identity {
		return position, errors.New("parent journal header identity differs")
	}
	last := max(int64(0), info.Size()-(4<<20))
	tail, err := io.ReadAll(io.NewSectionReader(f, last, info.Size()-last))
	if err != nil {
		return position, err
	}
	if len(tail) == 0 || tail[len(tail)-1] != '\n' {
		return position, errors.New("parent verification journal ends with an incomplete record")
	}
	if last != 0 {
		_, tail, _ = bytes.Cut(tail, []byte{'\n'})
	}
	if len(tail) == 0 {
		return position, errors.New("parent verification journal tail has no complete receipt")
	}
	var incomplete *syncRow
	for line := range bytes.SplitSeq(tail[:len(tail)-1], []byte{'\n'}) {
		var row syncRow
		if err := json.Unmarshal(line, &row); err != nil {
			return position, fmt.Errorf("read parent verification journal tail: %w", err)
		}
		switch row.Kind {
		case "verified", "verification-retry", "verification-invalidated", "phase-regression", "phase-scope", "legacy-round-repair", "copied":
			position, incomplete = syncPhasePosition{}, nil
		case "phase-position":
			if row.Position == nil {
				return position, errors.New("missing phase-position receipt in parent journal")
			}
			if row.Position.Phase == "complete" && row.Position.Round == position.Round &&
				row.Position.Done == row.Position.Total && row.Position.Options == position.Options {
				continue
			}
			position, incomplete = *row.Position, nil
		case "verification-incomplete":
			incomplete = &row
		}
	}
	if position.Phase != "verify" || !position.Complete || position.Round <= 0 ||
		position.Done != position.Total || position.Options != syncCheckpointOptions(o) {
		return position, errors.New("parent lacks an exact completed verification phase receipt")
	}
	if incomplete != nil {
		if !incomplete.SelectionComplete || incomplete.Round != position.Round || len(incomplete.Selected) == 0 {
			return position, errors.New("parent has an unknown or mismatched terminal verification selection")
		}
		selected := make(map[string]bool, len(incomplete.Selected))
		for _, name := range incomplete.Selected {
			if _, ok := quarantine[name]; !ok {
				return position, fmt.Errorf("terminal residual %q has no quarantine evidence", name)
			}
			selected[name] = true
		}
		for _, residual := range position.Summary.Residual {
			if !selected[residual.Name] {
				return position, fmt.Errorf("terminal residual %q has no complete named selection", residual.Name)
			}
		}
	} else if len(position.Summary.Residual) != 0 {
		return position, errors.New("parent has residuals without terminal named evidence")
	}
	return position, nil
}

func readCloseoutNames(path string, ledger map[string]syncIssue) (map[string]syncIssue, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, "", err
	}
	defer f.Close()
	h := sha256.New()
	scanner := bufio.NewScanner(io.TeeReader(f, h))
	scanner.Buffer(make([]byte, 4096), 1<<20)
	rows := make(map[string]syncIssue)
	for scanner.Scan() {
		name := scanner.Text()
		if name == "" {
			continue
		}
		issue, ok := ledger[name]
		if !ok {
			return nil, "", fmt.Errorf("unknown quarantine name %q in %s", name, path)
		}
		if _, duplicate := rows[name]; duplicate {
			return nil, "", fmt.Errorf("duplicate quarantine name %q in %s", name, path)
		}
		rows[name] = issue
	}
	if err := scanner.Err(); err != nil {
		return nil, "", err
	}
	return rows, fmt.Sprintf("%x", h.Sum(nil)), nil
}

func (in closeoutInputs) capture(name string, optional bool) error {
	f, err := os.Lstat(filepath.Join(in.parent, name))
	if optional && errors.Is(err, os.ErrNotExist) {
		in.files[name] = nil
		return nil
	}
	if err != nil {
		return err
	}
	if !f.Mode().IsRegular() {
		return fmt.Errorf("parent evidence %s is not a regular file", name)
	}
	in.files[name] = f
	return nil
}

func (in closeoutInputs) checkUnchanged() error {
	for name, before := range in.files {
		after, err := os.Lstat(filepath.Join(in.parent, name))
		if before == nil && errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil || before == nil || !os.SameFile(before, after) ||
			before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) || before.Mode() != after.Mode() {
			return fmt.Errorf("%w: parent evidence %s changed during closeout", ErrSyncNotReady, name)
		}
	}
	return nil
}

func (in closeoutInputs) manifest(ctx context.Context, o syncOptions, r syncReadyOptions, args syncCloseoutOptions) (closeoutManifest, error) {
	horizon := in.frontier.scope.Now - int64(in.frontier.scope.Settle.Seconds())
	files := map[string]string{}
	for name, info := range in.files {
		files[name] = ""
		if info == nil {
			continue
		}
		digest, err := closeoutDigest(ctx, filepath.Join(in.parent, name))
		if err != nil {
			return closeoutManifest{}, err
		}
		files[name] = digest
	}
	if err := in.checkUnchanged(); err != nil {
		return closeoutManifest{}, err
	}
	summary := in.position.Summary
	return closeoutManifest{
		Schema: 2, Scope: frozenDonorScope, Parent: in.parent,
		ParentIdentity: in.frontier.scope.Identity, ParentREADYInputs: in.report.ScopeKey,
		Files: files, CatalogRows: int64(summary.Discovered), VerificationRound: in.position.Round,
		ExcludedTargetOnly: int64(summary.OnTarget - summary.Both), CopiedDonorNames: int64(summary.Copied),
		FrontierLayout: "40 bytes per non-accepted donor name: little-endian uint64 parent catalog ordinal (zero-based), then 32-byte original-scope combined stamp, donor-only stamp for a covered recheck, or zero for a missing-name exception",
		ProofIntervals: append(append(syncRanges(nil), o.windows...), syncRange{Name: "history", From: 1, Until: horizon}),
		ParityPeriod:   r.period, HistoryUntil: horizon,
		RecheckSHA256: in.recheckSHA256, AcceptSHA256: in.acceptSHA256, MaxRecheckNames: args.maxRecheck, MaxMissingNames: args.maxMissing,
	}, nil
}

func closeoutDigest(ctx context.Context, path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	buf := make([]byte, 1<<20)
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		n, readErr := f.Read(buf)
		h.Write(buf[:n])
		if readErr == io.EOF {
			return fmt.Sprintf("%x", h.Sum(nil)), nil
		}
		if readErr != nil {
			return "", readErr
		}
	}
}

func canonicalCloseoutPath(path string) (string, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	var suffix []string
	for {
		resolved, err := filepath.EvalSymlinks(path)
		if err == nil {
			return filepath.Join(append([]string{resolved}, suffix...)...), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("cannot resolve closeout path %s", path)
		}
		suffix = append([]string{filepath.Base(path)}, suffix...)
		path = filepath.Dir(path)
	}
}

func closeoutContains(dir, path string) bool {
	rel, err := filepath.Rel(dir, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func openCloseoutOutput(path string, manifest closeoutManifest) (_ *os.File, _ string, err error) {
	if err := os.MkdirAll(path, 0700); err != nil {
		return nil, "", err
	}
	if info, e := os.Lstat(filepath.Join(path, "command.lock")); e == nil && !info.Mode().IsRegular() {
		return nil, "", errors.New("closeout output command.lock must be a regular file")
	} else if e != nil && !errors.Is(e, os.ErrNotExist) {
		return nil, "", e
	}
	lock, err := lockResumeState(filepath.Join(path, "command"))
	if err != nil {
		return nil, "", err
	}
	defer func() {
		if err != nil {
			lock.Close()
		}
	}()
	want, err := json.Marshal(manifest)
	if err != nil {
		return nil, "", err
	}
	want = append(want, '\n')
	manifestPath := filepath.Join(path, closeoutManifestFile)
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, "", err
	}
	managed, sealed := false, false
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			return nil, "", fmt.Errorf("unexpected closeout output entry %s", entry.Name())
		}
		switch entry.Name() {
		case "command.lock":
		case closeoutManifestFile:
			managed = true
		case "ready.json":
			sealed = true
		case closeoutFrontierFile, closeoutCheckpointFile, closeoutProgressFile, closeoutEvidenceFile, closeoutRechecksFile, readySampleJournal, "quarantine.json":
		default:
			if !closeoutTemporary(entry.Name()) {
				return nil, "", fmt.Errorf("unexpected closeout output file %s", entry.Name())
			}
		}
	}
	if managed {
		got, err := os.ReadFile(manifestPath)
		if err != nil {
			return nil, "", err
		}
		if !bytes.Equal(got, want) {
			return nil, "", fmt.Errorf("%w: closeout manifest binding changed; use a separate output state after reviewing the parent evidence", ErrSyncNotReady)
		}
		if sealed {
			return nil, "", errors.New("closeout output already contains a published READY seal")
		}
		for _, entry := range entries {
			if closeoutTemporary(entry.Name()) {
				if err := os.Remove(filepath.Join(path, entry.Name())); err != nil {
					return nil, "", err
				}
			}
		}
	} else {
		if len(entries) != 1 {
			return nil, "", errors.New("closeout output contains files without a binding manifest")
		}
		if err := atomicStateJSON(manifestPath, manifest); err != nil {
			return nil, "", err
		}
	}
	return lock, fmt.Sprintf("%x", sha256.Sum256(want)), nil
}

func closeoutTemporary(name string) bool {
	return strings.HasPrefix(name, ".closeout-frontier-") || strings.HasPrefix(name, ".closeout-rechecks-") || strings.HasPrefix(name, ".state-")
}
