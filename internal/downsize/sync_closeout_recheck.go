package downsize

import (
	"context"
	"encoding/binary"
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
		}, nil)
		recheckRate = closeoutNamesPerSecond(rechecked, started)
	}
	required := int64(len(in.recheck)) + pass.changed + pass.noSaved
	if required > int64(args.maxRecheck) {
		err = errors.Join(err, fmt.Errorf("%w: %d named rechecks exceed --max-recheck-names=%d", ErrSyncNotReady, required, args.maxRecheck))
	}
	_, fenceErr := closeoutProcesses(ctx, o, r, b, in.processes)
	err = errors.Join(err, pass.unknownErr, fenceErr, in.checkUnchanged())
	fields := pass.pilotCounts(in)
	fields["names_per_second"] = tokenRate
	fields["rechecked"] = rechecked
	fields["recheck_names_per_second"] = recheckRate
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
		estimated += int64(math.Ceil(float64(ordinaryScope) * float64(p.changed+p.noSaved) / float64(p.ordinarySeen)))
	}
	return map[string]any{
		"scope_names": p.donorNames, "total_scope_names": scope, "token_names": p.tokens,
		"reused": p.reused, "changed_stamp": p.changed, "no_saved_stamp": p.noSaved, "unknown_token": p.unknown,
		"accepted": p.accepted, "quarantine_rechecks": p.quarantine, "named_rechecks": p.namedRechecks(),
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
func verifyCloseoutDeltas(ctx context.Context, o syncOptions, b syncReadyBackend, frontier syncFrontier, total, resumed int64, next func() (closeoutDelta, bool, error), out *os.File) (int64, error) {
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
			"done": resumed + completed, "remaining": total - resumed - completed, "resumed": resumed,
			"names_per_second": closeoutNamesPerSecond(completed, started),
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
			stamps, err := verifyCloseoutBatch(work, s, b, batch)
			if err != nil {
				return err
			}
			mu.Lock()
			defer mu.Unlock()
			if out != nil {
				if err := patchCloseoutBatch(out, &scratch, &frontier, batch, stamps); err != nil {
					return err
				}
			}
			completed += int64(len(batch))
			if time.Since(lastReport) >= 10*time.Second {
				if out != nil {
					if err := out.Sync(); err != nil {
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
	if out != nil {
		err = errors.Join(err, out.Sync())
	}
	if err == nil && resumed+completed != total {
		err = fmt.Errorf("closeout recheck plan covered %d of %d names", resumed+completed, total)
	}
	if total > 0 {
		report()
	}
	return completed, err
}

// The parent verifier uses the frozen horizon and compares digests before
// reading individual points. A new registration needs this independent proof.
func verifyCloseoutBatch(ctx context.Context, s *syncer, b syncReadyBackend, batch []closeoutDelta) ([]syncProof, error) {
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
	before, err := closeoutStamps(ctx, s, names)
	if err != nil {
		return nil, fmt.Errorf("%w: before named recheck starting at %q: %v", ErrSyncNotReady, names[0], err)
	}
	for i, name := range names {
		if before[i] == (syncProof{}) {
			return nil, fmt.Errorf("%w: unknown mutation fence before named recheck of %q", ErrSyncNotReady, name)
		}
	}
	policies := readReadyPolicyBatch(ctx, s.o, b, names)
	if policies.err != nil {
		return nil, fmt.Errorf("%w: policy recheck starting at %q: %v", ErrSyncNotReady, names[0], policies.err)
	}
	var missingPolicy []string
	for _, name := range names {
		target, onTarget := policies.target[name]
		donor, onDonor := policies.sources[0][name]
		switch {
		case !onDonor:
			// A catalog donor name can now be absent on the donor. The
			// digest comparison and token fence still apply to this name.
		case !onTarget:
			missingPolicy = append(missingPolicy, name)
		case !readyPoliciesEqual(donor, target):
			return nil, fmt.Errorf("%w: policy recheck lacks matching target and donor policy for %q", ErrSyncNotReady, name)
		}
	}
	row, err := s.verifyBatch(ctx, 1, names)
	if err != nil {
		return nil, fmt.Errorf("%w: named recheck starting at %q: %v", ErrSyncNotReady, names[0], err)
	}
	if problems := closeoutRecheckProblems(row); len(problems) != 0 {
		return nil, fmt.Errorf("%w: named recheck has unresolved evidence: %s", ErrSyncNotReady, strings.Join(problems, ", "))
	}
	for _, name := range missingPolicy {
		if !slices.Contains(row.Resolved, syncSkip{name, "absent_all_sources"}) {
			return nil, fmt.Errorf("%w: policy recheck lacks matching target and donor policy for %q", ErrSyncNotReady, name)
		}
	}
	after, err := closeoutStamps(ctx, s, names)
	if err != nil {
		return nil, fmt.Errorf("%w: after named recheck starting at %q: %v", ErrSyncNotReady, names[0], err)
	}
	for i, name := range names {
		if after[i] != before[i] {
			return nil, fmt.Errorf("%w: mutation fence changed or expired during named recheck of %q", ErrSyncNotReady, name)
		}
	}
	return after, nil
}

func patchCloseoutBatch(out *os.File, scratch *[]byte, frontier *syncFrontier, batch []closeoutDelta, stamps []syncProof) error {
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
			sealed := frontier.record(delta.name, stamps[i])
			copy(record[8:], sealed[:])
		}
		if _, err := out.WriteAt(block, from); err != nil {
			return err
		}
		start = end
	}
	return nil
}
