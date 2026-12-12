package downsize

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"
)

const frozenDonorScope = "frozen-donor"

type syncCloseoutOptions struct {
	enabled                          bool
	scope, output, recheck, accept   string
	maxRecheck, pilot, pilotRechecks int
	maxMissing                       int
	configSHA256                     string
}

func (o *syncCloseoutOptions) register(flags *flag.FlagSet) {
	flags.BoolVar(&o.enabled, "closeout-only", false, "seal a completed verification without copying points; requires --resume and separate --output-state")
	flags.StringVar(&o.scope, "closeout-scope", "", "with --closeout-only: frozen-donor")
	flags.StringVar(&o.output, "output-state", "", "separate directory for the closeout manifest, journal and READY seal")
	flags.StringVar(&o.recheck, "recheck-quarantine", "", "file of saved quarantine names to verify again, one name per line")
	flags.StringVar(&o.accept, "accept-quarantine", "", "file of saved quarantine names to list as READY_EXCEPT exceptions")
	flags.IntVar(&o.maxRecheck, "max-recheck-names", 0, "maximum combined count of quarantine rechecks and donor names with unknown proofs or missing or changed mutation stamps")
	flags.IntVar(&o.maxMissing, "max-missing-names", 1000, "maximum names with missing donor points after recheck before closeout aborts")
	flags.IntVar(&o.pilot, "pilot-names", 0, "scan the first N donor names and time a sample of named rechecks without publishing")
	flags.IntVar(&o.pilotRechecks, "pilot-rechecks", 2000, "with --pilot-names: verify up to N named rechecks to measure throughput")
}

func syncCloseoutFlag(name string) bool {
	switch name {
	case "closeout-only", "closeout-scope", "output-state", "recheck-quarantine", "accept-quarantine", "max-recheck-names", "max-missing-names", "pilot-names", "pilot-rechecks":
		return true
	}
	return false
}

func (o syncCloseoutOptions) validate(explicit map[string]bool, resume string, streams int) error {
	for name := range explicit {
		if !o.enabled && name != "closeout-only" && syncCloseoutFlag(name) {
			return fmt.Errorf("--%s requires --closeout-only", name)
		}
		if o.enabled && !syncCloseoutFlag(name) && name != "resume" && name != "streams" && name != "timeout" {
			return fmt.Errorf("--closeout-only has fixed parent inputs; --%s is unsupported", name)
		}
	}
	if !o.enabled {
		return nil
	}
	if resume == "" || o.scope != frozenDonorScope || o.output == "" || o.recheck == "" || o.accept == "" || !explicit["max-recheck-names"] {
		return errors.New("--closeout-only requires --resume, --closeout-scope=frozen-donor, --output-state, --recheck-quarantine, --accept-quarantine and --max-recheck-names")
	}
	if o.maxRecheck < 0 || o.maxMissing < 0 || explicit["pilot-names"] && o.pilot <= 0 || streams <= 0 {
		return errors.New("closeout requires nonnegative recheck and missing-name limits, positive streams and, when set, a positive pilot size")
	}
	if explicit["pilot-rechecks"] && (o.pilot <= 0 || o.pilotRechecks < 0) {
		return errors.New("--pilot-rechecks requires --pilot-names and a nonnegative recheck count")
	}
	return nil
}

func (c *syncCommand) runFrozenDonorCloseout(ctx context.Context) error {
	c.live.auth = &hostTokenCache{readSecret: func() ([]byte, error) { return os.ReadFile(c.jwtSecret) }}
	c.live.authOrigins = append([]string{c.sync.to}, c.sync.from...)
	c.live.copyStreams = c.sync.streams
	c.live.noCopy = true
	if len(c.sync.from) == 1 {
		c.live.requireRegisteredProofs = c.sync.from[0]
	}
	backend := newSyncLiveBackend(c.live)
	defer backend.client.CloseIdleConnections()
	defer backend.m.client.CloseIdleConnections()
	if c.health.enabled {
		backend.health = newTargetHealthGate(c.sync.to, c.health.high, c.health.low)
		defer backend.health.monitor(ctx, targetHealthURL(c.sync.to, c.ready.metricsPort), 10*time.Second)()
	}
	return runFrozenDonorCloseout(ctx, c.sync, c.ready, c.closeout, backend)
}

type frozenDonorSeal struct {
	readyReport
	ManifestSHA256       string      `json:"manifest_sha256"`
	FrontierSHA256       string      `json:"frontier_sha256"`
	DonorNames           int64       `json:"donor_names"`
	ExcludedTargetOnly   int64       `json:"excluded_target_only"`
	CopiedDonorNames     int64       `json:"copied_donor_names"`
	ValidatedStamps      int64       `json:"validated_stamps"`
	ReusedStamps         int64       `json:"reused_stamps"`
	RecheckedNameCount   int64       `json:"rechecked_name_count"`
	UnknownProofRechecks int64       `json:"unknown_proof_rechecks"`
	ChangedSavedStamps   int64       `json:"rechecked_changed_saved_stamp_count"`
	TargetTokenChanges   int64       `json:"target_changed_during_recheck_count"`
	MissingNameCount     int64       `json:"missing_name_count"`
	MissingNames         []syncIssue `json:"missing_names,omitempty"`
	RechecksFile         string      `json:"rechecks_file"`
	RechecksSHA256       string      `json:"rechecks_sha256"`
	AcceptedQuarantine   []syncIssue `json:"accepted_quarantine"`
	TokenPassStarted     time.Time   `json:"token_pass_started"`
}

func runFrozenDonorCloseout(ctx context.Context, o syncOptions, r syncReadyOptions, args syncCloseoutOptions, b syncReadyBackend) error {
	if len(o.from) != 1 || o.ring != "" || o.restartWindow || o.changedSince != 0 || !o.includeShort ||
		!o.fullHistory || o.sampleEvery != 1 || r.noReady || r.proofBlock != "" || r.scope != "full-history" {
		return fmt.Errorf("%w: frozen-donor closeout requires a single-donor full-history READY parent with short retention included and no ring or recovery scope", ErrSyncNotReady)
	}
	if reasons := readyPrerequisites(o, r); len(reasons) != 0 {
		return fmt.Errorf("%w: %s", ErrSyncNotReady, strings.Join(reasons, "; "))
	}
	if _, ok := b.(syncProofBackend); !ok {
		return fmt.Errorf("%w: bounded mutation proof backend is required", ErrSyncNotReady)
	}
	parent, err := canonicalCloseoutPath(o.state)
	if err != nil {
		return err
	}
	output, err := canonicalCloseoutPath(args.output)
	if err != nil {
		return err
	}
	if closeoutContains(parent, output) || closeoutContains(output, parent) {
		return errors.New("--output-state must be disjoint from the parent state directory")
	}
	o.state = parent
	// Normal sync holds this lock exclusively before saving config or mutating
	// the catalog. An existing lock can be shared through a read-only descriptor.
	lock, err := os.Open(filepath.Join(parent, "command.lock"))
	if err != nil {
		return fmt.Errorf("open parent command lock read-only: %w", err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("parent sync is active: %w", err)
	}
	inputs, err := loadCloseoutInputs(o, r, args)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrSyncNotReady, err)
	}
	if _, err := closeoutProcesses(ctx, o, r, b, inputs.processes); err != nil {
		return err
	}
	inputs.donorStamps, err = loadCloseoutDonorStamps(ctx, parent, inputs.position.Round)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrSyncNotReady, err)
	}
	defer inputs.donorStamps.close()
	if args.pilot > 0 {
		return runCloseoutPilot(ctx, o, r, b, inputs, args)
	}
	manifest, err := inputs.manifest(ctx, o, r, args)
	if err != nil {
		return err
	}
	outputLock, manifestSHA, err := openCloseoutOutput(output, manifest)
	if err != nil {
		return err
	}
	defer outputLock.Close()

	report := frozenDonorSeal{
		readyReport: readyReport{
			Schema: 1, Scope: frozenDonorScope, DataScopeKey: inputs.report.DataScopeKey,
			ScopeKey: manifestSHA, Target: o.to, Sources: o.from, Windows: o.windows,
			Period: r.period, GapLedgerComplete: r.gapsComplete, ProofState: output,
			Processes: inputs.processes, HistoryVerifiedUntil: manifest.HistoryUntil,
			Counts: map[string]readyCount{}, Sample: inputs.report.Sample,
			NamesSHA256: o.namesHash, Prefix: o.prefix,
			Exclusions: []string{
				"target-only names and donor names added after discovery",
				"archive-expiration boundary plus 2400s margin",
				"newest unsettled points outside explicit gap windows",
			},
			UnrecoverableReason: "Parity certifies available donor points in the frozen scope.",
		},
		ManifestSHA256: manifestSHA,
	}
	stage, err := openCloseoutStage(output, manifestSHA, manifest, &inputs.frontier, args.maxMissing)
	if err != nil {
		return err
	}
	defer stage.close()
	report.TokenPassStarted = time.Now().UTC()
	pass, err := scanCloseoutStamps(ctx, o, b, inputs, args, stage)
	if err != nil {
		return err
	}
	if err := stage.checkpoint(); err != nil {
		return err
	}
	if _, err := verifyCloseoutDeltas(ctx, o, b, inputs.frontier, pass.namedRechecks(), stage.resumed, stage.nextDelta, &stage.results, stage); err != nil {
		return err
	}

	checkOptions := o
	checkOptions.state = output
	checkOptions.issues = &syncIssues{quarantined: inputs.accept}
	r.closeoutHorizon = manifest.HistoryUntil
	r.closeoutMissing = make(map[string]bool, len(stage.results.missing))
	for _, issue := range stage.results.missing {
		r.closeoutMissing[issue.Name] = true
	}
	// Policy still covers the catalog; names with measured holes are omitted
	// from the parity sample because their exceptions are already recorded.
	if err := os.Remove(filepath.Join(output, readySampleJournal)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := readySampleChecks(ctx, checkOptions, r, b, parent, &report.readyReport); err != nil {
		return fmt.Errorf("%w: READY policy/read-back: %v", ErrSyncNotReady, err)
	}
	if len(report.Reasons) > 0 {
		return fmt.Errorf("%w: READY policy/read-back: %s", ErrSyncNotReady, strings.Join(report.Reasons, "; "))
	}
	if pass.donorNames-pass.accepted != int64(report.PolicyNames) {
		return fmt.Errorf("%w: policy pass covered %d names, token pass covered %d", ErrSyncNotReady, report.PolicyNames, pass.donorNames-pass.accepted)
	}
	audit, err := os.CreateTemp(output, ".closeout-rechecks-*")
	if err != nil {
		return err
	}
	defer os.Remove(audit.Name())
	err = stage.writeAudit(ctx, audit)
	if err := errors.Join(err, audit.Sync(), audit.Close()); err != nil {
		return err
	}
	report.FrontierSHA256, err = closeoutDigest(ctx, stage.checkpointPath)
	if err != nil {
		return err
	}
	report.RechecksSHA256, err = closeoutDigest(ctx, audit.Name())
	if err != nil {
		return err
	}
	report.Processes, err = closeoutProcesses(ctx, o, r, b, inputs.processes)
	if err != nil {
		return err
	}
	if err := inputs.checkUnchanged(); err != nil {
		return err
	}

	report.DonorNames, report.ExcludedTargetOnly = pass.donorNames, pass.targetOnly
	report.CopiedDonorNames = pass.copied
	report.ValidatedStamps, report.ReusedStamps = pass.tokens, pass.reused
	report.RecheckedNameCount = pass.namedRechecks()
	report.UnknownProofRechecks = stage.results.unknownProof
	report.ChangedSavedStamps = stage.results.changedSaved
	report.TargetTokenChanges = stage.results.targetChanged
	report.MissingNameCount = stage.results.missingCount
	report.MissingNames = stage.results.missing
	sort.Slice(report.MissingNames, func(i, j int) bool {
		return report.MissingNames[i].Name < report.MissingNames[j].Name
	})
	report.RechecksFile = closeoutRechecksFile
	if report.RecheckedNameCount <= closeoutInlineRechecks {
		report.RecheckedNames = stage.inlineNames
	}
	report.Verdict = "READY"
	for _, issue := range inputs.accept {
		report.AcceptedQuarantine = append(report.AcceptedQuarantine, issue)
	}
	sort.Slice(report.AcceptedQuarantine, func(i, j int) bool {
		return report.AcceptedQuarantine[i].Name < report.AcceptedQuarantine[j].Name
	})
	quarantine := append(append([]syncIssue(nil), report.AcceptedQuarantine...), report.MissingNames...)
	sort.Slice(quarantine, func(i, j int) bool {
		return quarantine[i].Name < quarantine[j].Name
	})
	report.Quarantined = int64(len(quarantine))
	if report.Quarantined > 0 {
		report.Verdict = "READY_EXCEPT"
		report.QuarantinePath = filepath.Join(output, "quarantine.json")
		if err := atomicStateJSON(report.QuarantinePath, quarantine); err != nil {
			return err
		}
	}
	if err := stage.frontier.Close(); err != nil {
		return err
	}
	if err := os.Rename(stage.checkpointPath, filepath.Join(output, closeoutFrontierFile)); err != nil {
		return err
	}
	if err := os.Rename(audit.Name(), filepath.Join(output, closeoutRechecksFile)); err != nil {
		return err
	}
	if err := syncDirectory(output); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	report.Finished = o.now().Unix()
	seal := filepath.Join(output, "ready.json")
	if err := atomicStateJSON(seal, report); err != nil {
		return err
	}
	for _, file := range []*os.File{stage.progress, stage.evidence} {
		if err := os.Remove(file.Name()); err != nil {
			event("sync_closeout_cleanup_error", map[string]any{"path": file.Name(), "error": err.Error()})
		}
	}
	event("sync_ready", map[string]any{
		"verdict": report.Verdict, "scope": frozenDonorScope, "path": seal,
		"donor_names": report.DonorNames, "excluded_target_only": report.ExcludedTargetOnly,
		"unknown_proof_rechecks": report.UnknownProofRechecks,
	})
	if report.Quarantined > 0 {
		return fmt.Errorf("%w: %d named exceptions in %s", ErrSyncQuarantined, report.Quarantined, report.QuarantinePath)
	}
	return nil
}

func closeoutProcesses(ctx context.Context, o syncOptions, r syncReadyOptions, b syncReadyBackend, expected map[string]readyProcess) (map[string]readyProcess, error) {
	current := make(map[string]readyProcess, len(expected))
	for _, store := range append([]string{o.to}, o.from...) {
		start, err := b.Process(ctx, store, r.metricsPort)
		if err != nil {
			return nil, fmt.Errorf("%w: read %s process start: %v", ErrSyncNotReady, store, err)
		}
		if start != expected[store].Start {
			return nil, fmt.Errorf("%w: %s process start changed from %g to %g; restart recovery requires a separate run", ErrSyncNotReady, store, expected[store].Start, start)
		}
		current[store] = readyProcess{Start: start, Observed: o.now().Unix()}
	}
	return current, nil
}
