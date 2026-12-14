package downsize

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

func runCloseoutPilot(ctx context.Context, o syncOptions, r syncReadyOptions, b syncReadyBackend, in closeoutInputs, args syncCloseoutOptions) error {
	started := time.Now()
	pass, err := scanCloseoutStamps(ctx, o, b, in, args, nil)
	tokenRate := closeoutNamesPerSecond(pass.tokens+pass.unknown, started)
	var rechecked int64
	var recheckRate float64
	summary := closeoutRecheckSummary{maxMissing: args.maxMissing}
	if err == nil && len(pass.sample) > 0 {
		started = time.Now()
		index := 0
		rechecked, err = verifyCloseoutDeltas(ctx, o, b, in.frontier, int64(len(pass.sample)), 0, func() (closeoutDelta, bool, error) {
			if index == len(pass.sample) {
				return closeoutDelta{}, false, nil
			}
			delta := pass.sample[index]
			index++
			return delta, true, nil
		}, &summary, nil)
		recheckRate = closeoutNamesPerSecond(rechecked, started)
	}
	required := int64(len(in.recheck)) + pass.ordinaryRechecks()
	if required > int64(args.maxRecheck) {
		err = errors.Join(err, fmt.Errorf("%w: %d named rechecks exceed --max-recheck-names=%d", ErrSyncNotReady, required, args.maxRecheck))
	}
	_, fenceErr := closeoutProcesses(ctx, o, r, b, in.processes)
	err = errors.Join(err, fenceErr, in.checkUnchanged())
	fields := pass.pilotCounts(in)
	fields["names_per_second"] = tokenRate
	fields["rechecked"] = rechecked
	fields["unknown_proof_rechecked"] = summary.unknownProof
	fields["recheck_names_per_second"] = recheckRate
	fields["recheck_batch"] = o.batch
	fields["recheck_streams"] = o.streams
	fields["target_changed_during_recheck"] = summary.targetChanged
	fields["missing_names"] = summary.missingCount
	if err != nil {
		fields["error"] = err.Error()
	}
	event("sync_closeout_pilot", fields)
	return err
}

func (p closeoutPass) pilotCounts(in closeoutInputs) map[string]any {
	scope := int64(in.position.Summary.Both) + int64(in.position.Summary.Copied)
	estimated := int64(len(in.recheck))
	if p.ordinarySeen > 0 {
		ordinaryScope := scope - int64(len(in.recheck)+len(in.accept))
		estimated += int64(math.Ceil(float64(ordinaryScope) * float64(p.ordinaryRechecks()) / float64(p.ordinarySeen)))
	}
	return map[string]any{
		"scope_names": p.donorNames, "total_scope_names": scope, "token_names": p.tokens,
		"reused": p.reused, "changed_stamp": p.changed, "no_saved_stamp": p.noSaved, "unknown_token": p.unknown,
		"unknown_proof_rechecks": p.unknown,
		"accepted":               p.accepted, "quarantine_rechecks": p.quarantine, "named_rechecks": p.namedRechecks(),
		"estimated_named_rechecks": estimated,
	}
}

func closeoutNamesPerSecond(names int64, started time.Time) float64 {
	if elapsed := time.Since(started).Seconds(); elapsed > 0 {
		return float64(names) / elapsed
	}
	return 0
}

// Each worker checks a disjoint batch. Serialize the compact frontier patches
// so that two batches can share a disk page, and persist completed batches even
// if a different worker fails or the caller cancels.
func verifyCloseoutDeltas(ctx context.Context, o syncOptions, b syncReadyBackend, frontier syncFrontier, total, resumed int64, next func() (closeoutDelta, bool, error), summary *closeoutRecheckSummary, stage *closeoutStage) (int64, error) {
	started := time.Now()
	lastReport := started
	o.noCopy = true
	s := &syncer{o: o, b: b, frontier: &frontier}
	group, work := errgroup.WithContext(ctx)
	group.SetLimit(o.streams)
	var mu sync.Mutex
	var scratch []byte
	var completed int64
	report := func() {
		event("sync_closeout_recheck_progress", map[string]any{
			"done": resumed + completed, "remaining": total - resumed - completed, "resumed": resumed + summary.resumedUnknown,
			"names_per_second":       closeoutNamesPerSecond(completed, started),
			"unknown_proof_rechecks": summary.unknownProof,
		})
	}
	if resumed > 0 {
		report()
	}
	var planErr error
	for work.Err() == nil {
		batch := make([]closeoutDelta, 0, o.batch)
		for len(batch) < o.batch {
			delta, ok, err := next()
			if err != nil || !ok {
				planErr = err
				break
			}
			batch = append(batch, delta)
		}
		if len(batch) == 0 || planErr != nil {
			break
		}
		group.Go(func() error {
			if err := work.Err(); err != nil {
				return err
			}
			results, err := verifyCloseoutBatch(work, s, batch)
			if err != nil {
				return err
			}
			mu.Lock()
			defer mu.Unlock()
			for i, delta := range batch {
				if stage != nil {
					if err := stage.writeResult(delta.ordinal, results[i]); err != nil {
						return err
					}
				}
				if err := summary.add(delta.name, results[i]); err != nil {
					return err
				}
			}
			if stage != nil {
				if err := patchCloseoutBatch(stage.frontier, &scratch, &frontier, batch, results); err != nil {
					return err
				}
			}
			completed += int64(len(batch))
			if time.Since(lastReport) >= 10*time.Second {
				if stage != nil {
					if err := stage.syncResults(); err != nil {
						return err
					}
				}
				report()
				lastReport = time.Now()
			}
			return nil
		})
		if len(batch) < o.batch {
			break
		}
	}
	err := errors.Join(planErr, group.Wait(), ctx.Err())
	if stage != nil {
		err = errors.Join(err, stage.syncResults(), stage.frontier.Sync())
	}
	if err == nil && resumed+completed != total {
		err = fmt.Errorf("closeout recheck plan covered %d of %d names", resumed+completed, total)
	}
	if total > 0 {
		report()
	}
	return completed, err
}

type closeoutRecheckSummary struct {
	maxMissing                                int
	missingCount, targetChanged, changedSaved int64
	unknownProof, resumedUnknown              int64
	missing                                   []syncIssue
}

func (s *closeoutRecheckSummary) add(name string, result closeoutResult) error {
	if result.unknownProof() {
		s.unknownProof++
	}
	if result.resumed {
		s.resumedUnknown++
	}
	if result.targetBefore != result.targetAfter {
		s.targetChanged++
	}
	if result.changedSaved {
		s.changedSaved++
	}
	if result.missing == 0 {
		return nil
	}
	s.missingCount++
	if s.missingCount > int64(s.maxMissing) {
		return fmt.Errorf("%w: %d named rechecks with missing donor points exceed --max-missing-names=%d (at %q)", ErrSyncNotReady, s.missingCount, s.maxMissing, name)
	}
	at := time.Unix(result.observed, 0).UTC()
	s.missing = append(s.missing, syncIssue{
		Name: name, Reason: fmt.Sprintf("%d missing donor points across verified windows", result.missing),
		Phase: "closeout-recheck", FirstSeen: at, LastSeen: at,
	})
	return nil
}

func verifyCloseoutBatch(ctx context.Context, s *syncer, batch []closeoutDelta) ([]closeoutResult, error) {
	for _, delta := range batch {
		if delta.replay != nil {
			return replayCloseoutBatch(ctx, s, batch)
		}
	}
	return verifyFreshCloseoutBatch(ctx, s, batch)
}

func replayCloseoutBatch(ctx context.Context, s *syncer, batch []closeoutDelta) ([]closeoutResult, error) {
	var names []string
	evidence := make(map[string][]closeoutReadEvidence)
	fresh := make([]closeoutDelta, 0, len(batch))
	positions := make([]int, 0, len(batch))
	results := make([]closeoutResult, len(batch))
	for i, delta := range batch {
		if delta.replay == nil {
			fresh = append(fresh, delta)
			positions = append(positions, i)
			continue
		}
		names = append(names, delta.name)
		evidence[delta.name] = delta.replay.reads
		results[i] = delta.replay.result
		results[i].resumed = true
	}
	if err := replayCloseoutEvidence(ctx, s, names, evidence); err != nil {
		return nil, fmt.Errorf("revalidate completed rechecks: %w", err)
	}
	if len(fresh) > 0 {
		checked, err := verifyFreshCloseoutBatch(ctx, s, fresh)
		if err != nil {
			return nil, err
		}
		for i, result := range checked {
			results[positions[i]] = result
		}
	}
	return results, nil
}

// Share the parent's digest-first comparator and point fallback. The metadata
// read supplies serving archives for names with a known donor token.
func verifyFreshCloseoutBatch(ctx context.Context, s *syncer, batch []closeoutDelta) ([]closeoutResult, error) {
	names := make([]string, len(batch))
	for i, delta := range batch {
		names[i] = delta.name
		s.masks.Store(delta.name, uint64(1))
	}
	defer func() {
		for _, name := range names {
			s.masks.Delete(name)
		}
	}()

	var metadata syncStampRead
	before, err := closeoutStamps(ctx, s, names, nil, &metadata)
	if err != nil {
		return nil, fmt.Errorf("%w: before named recheck starting at %q: %v", ErrSyncNotReady, names[0], err)
	}
	var unknownNames []string
	for i, name := range names {
		if batch[i].donor == (syncProof{}) {
			unknownNames = append(unknownNames, name)
			continue
		}
		donor := closeoutDonorToken(metadata.tokens[1][i])
		switch {
		case donor == (syncProof{}):
			return nil, fmt.Errorf("%w: unknown donor mutation fence before named recheck of %q", ErrSyncNotReady, name)
		case donor != batch[i].donor:
			return nil, fmt.Errorf("%w: donor stamp changed before named recheck of %q", ErrSyncNotReady, name)
		}
	}

	knownNames := names
	var capture *closeoutEvidence
	if len(unknownNames) > 0 {
		capture = &closeoutEvidence{donor: s.o.from[0], names: make(map[string][]closeoutReadEvidence, len(unknownNames))}
		for _, name := range unknownNames {
			capture.names[name] = nil
		}
		knownNames = make([]string, 0, len(names)-len(unknownNames))
		for _, name := range names {
			if _, unknown := capture.names[name]; !unknown {
				knownNames = append(knownNames, name)
			}
		}
		ctx = context.WithValue(ctx, closeoutEvidenceKey{}, capture)
		// Mutation metadata can omit the schema when the token is unknown.
		// Read it in one batch and include it in the donor comparison input.
		info, err := s.verifyInfo(ctx, capture.donor, unknownNames)
		if err != nil {
			return nil, fmt.Errorf("%w: donor schema for named recheck starting at %q: %v", ErrSyncNotReady, unknownNames[0], err)
		}
		if metadata.infos[1] == nil {
			metadata.infos[1] = make(map[string][]syncArchive, len(info))
		}
		for _, name := range unknownNames {
			if archives, found := info[name]; found {
				metadata.infos[1][name] = archives
			} else {
				delete(metadata.infos[1], name)
			}
		}
	}

	row, err := verifyCloseoutNames(ctx, s, names, metadata.infos[0], metadata.infos[1])
	if err != nil {
		return nil, fmt.Errorf("%w: named recheck starting at %q: %v", ErrSyncNotReady, names[0], err)
	}
	if problems := closeoutRecheckProblems(row); len(problems) != 0 {
		return nil, fmt.Errorf("%w: named recheck has unresolved evidence: %s", ErrSyncNotReady, strings.Join(problems, ", "))
	}

	var after [2][]string
	group, work := errgroup.WithContext(ctx)
	for i, requested := range [2][]string{names, knownNames} {
		if len(requested) == 0 {
			continue
		}
		host := s.o.to
		if i == 1 {
			host = s.o.from[0]
		}
		group.Go(func() error {
			tokens, bounded, err := s.windowProofsVersion(work, host, requested)
			if err != nil {
				return err
			}
			if !bounded || len(tokens) != len(requested) {
				return errors.New("bounded mutation proof unavailable")
			}
			after[i] = tokens
			return nil
		})
	}
	if capture != nil {
		group.Go(func() error { return replayCloseoutEvidence(work, s, unknownNames, capture.names) })
	}
	if err := group.Wait(); err != nil {
		return nil, fmt.Errorf("%w: after named recheck starting at %q: %v", ErrSyncNotReady, names[0], err)
	}

	results := make([]closeoutResult, len(names))
	positions := make(map[string]int, len(names))
	at := s.o.now().Unix()
	known := 0
	for i, name := range names {
		positions[name] = i
		result := &results[i]
		delta := batch[i]
		result.donor, result.observed = delta.donor, at
		if delta.donor == (syncProof{}) {
			result.evidence = encodeCloseoutEvidence(capture.names[name])
			result.donor = closeoutEvidenceStamp(result.evidence)
		} else {
			if after[1][known] == "" || after[1][known] != metadata.tokens[1][i] {
				return nil, fmt.Errorf("%w: donor mutation fence changed or expired during named recheck of %q", ErrSyncNotReady, name)
			}
			known++
			result.changedSaved = delta.changedSaved || delta.saved != (syncProof{}) && delta.saved != before[i]
		}
		// The bounded token is a SHA-256 digest of the individual window tokens.
		// An empty response stays zero and is printed as "-" in the audit.
		hex.Decode(result.targetBefore[:], []byte(metadata.tokens[0][i]))
		hex.Decode(result.targetAfter[:], []byte(after[0][i]))
	}
	for _, hole := range row.Holes {
		results[positions[hole.Name]].missing += int64(hole.Points)
	}
	for _, evidence := range row.Resolved {
		result := &results[positions[evidence.Name]]
		switch evidence.Reason {
		case "absent_all_sources":
			result.resolution = closeoutAbsentAll
		case "expected_absent_target_expiration":
			result.resolution = closeoutExpiredTarget
		}
	}
	return results, nil
}

// Compact the bounded donor token for the ordinal checkpoint. The full token
// is compared across the data reads, independently of serving-archive age.
func closeoutDonorToken(token string) (out syncProof) {
	if len(token) == 2*sha256.Size {
		hex.Decode(out[:], []byte(token[:2*len(out)]))
	}
	return out
}

func verifyCloseoutNames(ctx context.Context, s *syncer, names []string, target, donor map[string][]syncArchive) (syncRow, error) {
	ctx = withSyncDigestMemo(ctx)
	ctx = context.WithValue(ctx, syncReadFailuresKey{}, &syncReadFailures{names: map[string]string{}})
	row := syncRow{First: names[0], Last: names[len(names)-1]}
	var absent []string
	for _, name := range names {
		if len(target[name]) == 0 {
			absent = append(absent, name)
		}
	}
	excluded, err := expectedAbsent(ctx, s.b, s.o, absent)
	if err != nil {
		return row, err
	}
	if target == nil {
		target = make(map[string][]syncArchive)
	}
	var active, probe []string
	for _, name := range names {
		if excluded[name] {
			row.Resolved = append(row.Resolved, syncSkip{name, "expected_absent_target_expiration"})
			continue
		}
		active = append(active, name)
		if len(donor[name]) == 0 {
			probe = append(probe, name)
		} else if len(target[name]) == 0 {
			// A missing target index is still comparable using the donor archive.
			target[name] = donor[name]
		}
	}
	if len(probe) > 0 {
		if err := s.resolveAbsent(ctx, &row, probe, target); err != nil {
			return row, err
		}
	}
	if err := s.compareVerifiedNames(ctx, &row, active, target); err != nil {
		return row, err
	}
	finishVerifyReads(ctx, &row)
	if s.isDown(s.o.from[0]) {
		return row, fmt.Errorf("%w: donor unavailable while comparing frozen windows", errSyncStoreDown)
	}
	return row, nil
}

func patchCloseoutBatch(out *os.File, scratch *[]byte, frontier *syncFrontier, batch []closeoutDelta, results []closeoutResult) error {
	const maxSpan = 1 << 20
	for start := 0; start < len(batch); {
		end, from := start+1, batch[start].offset
		for end < len(batch) && batch[end].offset+closeoutRecordBytes-from <= maxSpan {
			end++
		}
		size := int(batch[end-1].offset + closeoutRecordBytes - from)
		*scratch = slices.Grow((*scratch)[:0], size)
		block := (*scratch)[:size]
		if _, err := out.ReadAt(block, from); err != nil {
			return err
		}
		for i := start; i < end; i++ {
			delta := batch[i]
			record := block[delta.offset-from:][:closeoutRecordBytes]
			if binary.LittleEndian.Uint64(record[:8]) != uint64(delta.ordinal) {
				return errors.New("closeout recheck plan and checkpoint ordinals differ")
			}
			var sealed [32]byte
			if results[i].missing == 0 {
				sealed = frontier.record(delta.name, results[i].donor)
			}
			copy(record[8:], sealed[:])
		}
		if _, err := out.WriteAt(block, from); err != nil {
			return err
		}
		start = end
	}
	return nil
}
