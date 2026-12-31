package prompart

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"golang.org/x/sync/errgroup"
)

type compactDeleteMark struct {
	Version          int
	Cohort           string
	Scope            v2part.Digest
	MirrorHoldSerial uint64 `json:",omitempty"`
	HoldSerial       uint64
	PrimaryETag      string `json:",omitempty"`
	MirrorETag       string `json:",omitempty"`
}

var errCompactProofIdentity = errors.New("compact proof object missing or replaced")

const (
	compactSweepTime       = time.Minute
	compactSweepSteps      = 16_384
	compactDeletePageLimit = 1000
)

// SweepCompactProofs drains ready proof work until blocked or out of budget.
// Each step rechecks authority and releases the sweep lock, so publication
// can make progress between durable transitions.
func (r *IntakeReclaimer) SweepCompactProofs(ctx context.Context, verify func(context.Context, IntakeCheckpointBase) (v2part.Digest, error)) error {
	if r.compact == nil {
		return ErrS3CatalogCoverage
	}
	work, cancel := context.WithTimeout(ctx, compactSweepTime)
	defer cancel()
	for range compactSweepSteps {
		if work.Err() != nil {
			break
		}
		r.sweepMu.Lock()
		advanced, err := r.sweepCompactProofStep(work, verify)
		r.sweepMu.Unlock()
		if err != nil {
			return err
		}
		if !advanced {
			break
		}
	}
	return ctx.Err()
}

func compactSweepAdvance(err error) (bool, error) { return err == nil, err }

func (r *IntakeReclaimer) sweepCompactProofStep(ctx context.Context, verify func(context.Context, IntakeCheckpointBase) (v2part.Digest, error)) (bool, error) {
	if err := r.verifyBucket(ctx); err != nil {
		return false, err
	}
	if err := r.reconcileCompactPending(ctx, false); err != nil {
		return false, err
	}
	f := r.lease.CheckpointFrontier()
	receipt, err := r.compact.publisher.source.readCatalogState(ctx, r.compact.prefix)
	if err != nil {
		return false, err
	}
	state := receipt.state.Compact
	if state == nil || !state.Ready || state.ReadOnly || state.Binding != r.binding || state.Base != f.Base {
		return false, ErrS3CatalogCoverage
	}
	if len(state.Committed) == 0 {
		if state.Pending != "" {
			return false, nil
		}
		return false, r.sweepCompactMetadata(ctx, f.Base)
	}
	// A stalled destination must not keep later recovery proofs alive.
	// Retire loose cohorts in order after the ready proof work is drained.
	progress := state.Committed[0]
	for _, entry := range state.Committed {
		if !entry.ProofDone && !entry.Done {
			progress = entry
			break
		}
	}
	cohort, packed, etag, err := r.readCompactEntry(ctx, progress.Cohort)
	if errors.Is(err, fs.ErrNotExist) && progress.Done {
		return compactSweepAdvance(r.dropFinishedCohort(ctx, f.Base, progress))
	}
	if err != nil {
		return false, err
	}
	if packed != nil {
		return compactSweepAdvance(r.unpackCompactPair(ctx, f.Base, progress, *packed, etag))
	}
	if progress.Done {
		if err := r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
			return r.removeCompactCohort(call, f.Base, progress.Cohort, etag, roots.Held)
		}); err != nil {
			return false, err
		}
		return compactSweepAdvance(r.dropFinishedCohort(ctx, f.Base, progress))
	}
	if progress.Predecessor != cohort.Before.Base ||
		f.Base.Through < cohort.After.Through || f.Base.Catalog.Scope != cohort.After.Catalog.Scope ||
		f.Base.Catalog.Through < cohort.After.Catalog.Through || f.Base == cohort.Before.Base ||
		progress.Next > len(cohort.Children) {
		return false, ErrS3CatalogCoverage
	}
	if progress.Obsolete != "" {
		return compactSweepAdvance(r.cleanCompactPlan(ctx, f.Base, progress, progress.Obsolete, true))
	}
	if progress.Cleaned < progress.Next {
		id := progress.Plan
		if id == "" {
			id = cohort.Children[progress.Cleaned].Plan
		}
		return compactSweepAdvance(r.cleanCompactPlan(ctx, f.Base, progress, id, false))
	}
	done := progress.Next == len(cohort.Children)
	if done || !progress.ProofDone && cohort.Children[progress.Next].Phase == compactLooseSeals {
		return compactSweepAdvance(r.updateCompactRegistry(ctx, f.Base, func(proof *compactProofRegistry) error {
			entry := findCompactProgress(proof, progress)
			if entry == nil || proof.ClosedThrough < cohort.After.Through {
				return ErrS3CatalogCoverage
			}
			proof.Complete = max(proof.Complete, cohort.After.Through)
			entry.ProofDone, entry.Done = true, done
			return nil
		}))
	}
	// The receipt authorizes only this specific descendant. Validate
	// recovery, including the live journal/loose tail, without the fence.
	source := r.compact.publisher.catalogReadback()
	current, err := source.committedCatalogMode(ctx, r.compact.prefix, r.compact.publisher.prefix, true)
	if err != nil {
		return false, err
	}
	// Journal/checkpoint retirement and newly covered loose seals can
	// advance independently. A generation may intersect either interval.
	before, after := cohort.Before.Base, cohort.After
	var coveredBefore uint64
	if before.Compact {
		coveredBefore = before.Catalog.Through
	}
	authority := compactCoverageScope(current, receipt)
	audit := compactClosureAudit{primary: authority, intervals: [2]compactOrdinalInterval{
		{before.Through, after.Through},
		{coveredBefore, after.Catalog.Through},
	}}
	ctx = context.WithValue(ctx, compactClosureAuditKey{}, audit)
	seal, err := verify(ctx, f.Base)
	if err != nil {
		return false, err
	}
	if seal == (v2part.Digest{}) || f.Base.Through == cohort.After.Through && cohort.Seal != seal {
		return false, ErrS3CatalogCoverage
	}
	id := progress.Plan
	if id == "" {
		id = cohort.Children[progress.Next].Plan
	}
	plan, _, err := r.readCompactChild(ctx, cohort, progress.Next, id)
	if err != nil {
		return false, err
	}
	key := r.planPrefix + id
	mark, cursor, cursorETag, err := r.readProgress(ctx, key, plan)
	if err != nil {
		return false, err
	}
	if mark.Compact != nil && !mark.Compact.valid(r.binding, progress.Cohort, plan.Compact.Loose != nil) {
		return false, ErrS3Corrupt
	}
	if cursor.Abandoned {
		return false, ErrS3CatalogCoverage // Preserve the receipt for the quarantined identity.
	}
	for _, ref := range plan.Keys[:cursor.Next] {
		r.stock.release(ref.Key)
	}
	if cursor.Next == len(plan.Keys) {
		return compactSweepAdvance(r.updateCompactRegistry(ctx, f.Base, func(proof *compactProofRegistry) error {
			entry := findCompactProgress(proof, progress)
			if entry == nil {
				return ErrS3CatalogCoverage
			}
			if loose := plan.Compact.Loose; loose != nil {
				if loose.Last > proof.LooseClosed {
					return ErrS3CatalogCoverage
				}
				if loose.First == proof.LooseComplete+1 {
					proof.LooseComplete = loose.Last
				}
			}
			entry.Next++
			return nil
		}))
	}
	now, _, err := r.observeOwner(ctx)
	if err != nil {
		return false, err
	}
	if now.Before(progress.Committed) || now.Before(mark.At) {
		return false, ErrS3CatalogCoverage
	}
	// Identity validation can read a whole bounded plan. Do it before
	// acquiring the owner mutex, then check each page again before DELETE.
	var identityErr error
	loose := plan.Compact.Loose != nil
	grace := max(plan.Grace, state.Grace, intakeRetentionMinimumGrace+r.timeout)
	markFrom := maxS3Time(mark.At, progress.Committed)
	checkBeforeSlot := loose && cursor.Next == 0 && !mark.At.IsZero() && !now.Before(markFrom.Add(grace)) &&
		mark.Compact.HoldSerial == state.HoldSerial && mark.Compact.PrimaryETag == current.etag &&
		state.Mirror != nil && mark.Compact.MirrorETag == state.Mirror.ETag
	if mark.At.IsZero() || checkBeforeSlot {
		identityErr = r.verifyCompactRemainder(ctx, plan, cursor)
		if identityErr != nil && !errors.Is(identityErr, errCompactProofIdentity) {
			return false, identityErr
		}
	}
	verifiedRoots := func(roots IntakeRetentionRoots) bool {
		proof := roots.compact.fence.state.Compact
		return findCompactProgress(proof, progress) != nil && proof.Base == f.Base &&
			compactCoverageScope(roots.compact.catalog, roots.compact.receipt) == authority &&
			r.compactClockAgrees(now, roots.compact.receipt.now) && roots.Catalog.Through >= f.Base.Catalog.Through
	}
	var waiting, advanced bool
	err = r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
		proof := roots.compact.fence.state.Compact
		if !verifiedRoots(roots) {
			return ErrS3CatalogCoverage
		}
		if loose && (!progress.ProofDone || proof.Complete < plan.After.Through || !compactLooseRootsReady(plan, roots)) {
			waiting = true
			return nil
		}
		if mark.At.IsZero() {
			if identityErr != nil {
				return r.fenced(call, f.Base, func(call context.Context) error {
					return r.quarantineCompactProof(call, key, cursor, cursorETag, identityErr)
				})
			}
			if compactPlanHeld(r.checkpoint, plan, roots.compact.active) {
				waiting = true
				return nil
			}
			advanced = true
			return r.activateCompactMark(call, f, key, cursorETag, progress, plan, cursor, roots, now)
		}
		held := compactPlanHeld(r.checkpoint, plan, roots.Held)
		// Proof keys cannot acquire new holds after closing. Loose plans
		// also depend on a live copy receipt and its independently fenced root.
		changed := (loose || cursor.Next == 0 && cursor.PageEnd == 0) && mark.Compact.HoldSerial != proof.HoldSerial
		changed = changed || loose && (mark.Compact.PrimaryETag != roots.compact.catalog.etag ||
			mark.Compact.MirrorETag != roots.compact.destination.etag)
		if changed && !held {
			advanced = true
			return r.replaceCompactMark(call, f.Base, roots, progress, id, plan, cursor, now)
		}
		grace := max(grace, proof.Grace)
		if held || now.Before(markFrom.Add(grace)) || roots.compact.receipt.now.Before(markFrom.Add(grace)) {
			waiting = true
			return nil
		}
		if loose && cursor.Next == 0 {
			if !checkBeforeSlot {
				return nil // The next visit can verify this slot's newly eligible closure.
			}
			if identityErr != nil {
				return r.fenced(call, f.Base, func(call context.Context) error {
					return r.quarantineCompactProof(call, key, cursor, cursorETag, identityErr)
				})
			}
		}
		if err := r.verifyBucket(call); err != nil {
			return err
		}
		advanced = true
		return r.deleteCompactPage(call, f, key, plan, cursor, cursorETag, roots.compact.fence, progress)
	})
	if err != nil || !waiting || progress.Next+1 == len(cohort.Children) {
		return advanced && err == nil, err
	}
	// Only the next unfinished child can dispatch DELETE. Independently
	// mark one later child while that child waits, so grace overlaps.
	return false, r.primeCompactMark(ctx, f, cohort, progress, now, verifiedRoots)
}

func (r *IntakeReclaimer) primeCompactMark(ctx context.Context, frontier IntakeCheckpointFrontier, cohort compactProofCohort,
	progress compactProofProgress, now time.Time, verifiedRoots func(IntakeRetentionRoots) bool,
) error {
	mode := r.compact
	if mode.primingCohort != progress.Cohort || mode.primingChild >= len(cohort.Children) {
		mode.primingCohort, mode.primingChild = progress.Cohort, progress.Next+1
	}
	index := max(mode.primingChild, progress.Next+1)
	mode.primingChild = index + 1
	id := cohort.Children[index].Plan
	plan, _, err := r.readCompactChild(ctx, cohort, index, id)
	if err != nil {
		return err
	}
	key := r.planPrefix + id
	mark, cursor, etag, err := r.readProgress(ctx, key, plan)
	if err != nil || !mark.At.IsZero() || cursor.Abandoned {
		return err
	}
	if err := r.verifyCompactRemainder(ctx, plan, cursor); err != nil {
		if plan.Compact.Loose != nil && errors.Is(err, errCompactProofIdentity) {
			return nil // Only the active child records a quarantined identity.
		}
		return err
	}
	return r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
		if !verifiedRoots(roots) {
			return ErrS3CatalogCoverage
		}
		if plan.Compact.Loose != nil && !compactLooseRootsReady(plan, roots) ||
			compactPlanHeld(r.checkpoint, plan, roots.compact.active) {
			return nil
		}
		return r.activateCompactMark(call, frontier, key, etag, progress, plan, cursor, roots, now)
	})
}

func findCompactProgress(proof *compactProofRegistry, expected compactProofProgress) *compactProofProgress {
	i := slices.Index(proof.Committed, expected)
	if i < 0 {
		return nil
	}
	return &proof.Committed[i]
}

func (m compactDeleteMark) valid(binding v2part.Digest, cohort string, loose bool) bool {
	if m.Version != 3 || m.Scope != binding || m.Cohort != cohort {
		return false
	}
	return loose && m.PrimaryETag != "" && m.MirrorETag != "" ||
		!loose && m.PrimaryETag == "" && m.MirrorETag == ""
}

func compactPlanHeld(checkpoint string, plan intakeDeletePlan, held map[string]struct{}) bool {
	if plan.Before.Base.Through != 0 {
		if _, ok := held[intakeBaseKey(checkpoint, plan.Owner, plan.Before.Base)]; ok {
			return true // A predecessor image protects its recovery chain and shards.
		}
	}
	if plan.Compact.Loose != nil {
		for key := range held {
			if strings.HasPrefix(key, "prom-intake-checkpoint-") ||
				strings.HasPrefix(key, "prom-journal-v1/") && strings.HasSuffix(key, "/owner") {
				return true // A rollback recovery root can reference the canonical slot.
			}
		}
	}
	for _, ref := range plan.Keys {
		if _, ok := held[ref.Key]; ok {
			return true
		}
	}
	return false
}

func (r *IntakeReclaimer) activateCompactMark(ctx context.Context, frontier IntakeCheckpointFrontier, key, etag string,
	progress compactProofProgress, plan intakeDeletePlan, cursor intakeSweepCursor, roots IntakeRetentionRoots, prior time.Time,
) error {
	return r.fencedCompactFrontier(ctx, frontier, func(call context.Context) error {
		var observed time.Time
		if _, err := r.putCursor(call, key+"/cursor", etag, cursor, &observed); err != nil {
			return err
		}
		if observed.Before(prior) || observed.Before(plan.Observed) || observed.Before(progress.Committed) {
			return ErrS3CatalogCoverage
		}
		mark := intakeDeleteMark{Plan: strings.TrimPrefix(key, r.planPrefix),
			At: observed,
			Compact: &compactDeleteMark{Version: 3, Cohort: progress.Cohort, Scope: r.binding,
				HoldSerial: roots.compact.fence.state.Compact.HoldSerial}}
		if plan.Compact.Loose != nil {
			mark.Compact.PrimaryETag = roots.compact.catalog.etag
			mark.Compact.MirrorETag = roots.compact.destination.etag
		}
		raw, err := json.Marshal(mark)
		if err != nil {
			return err
		}
		return r.readbackCompactMetadata(call, key+"/mark", raw, r.markLimit())
	})
}

func (r *IntakeReclaimer) replaceCompactMark(ctx context.Context, base IntakeCheckpointBase, roots IntakeRetentionRoots,
	progress compactProofProgress, id string, plan intakeDeletePlan, cursor intakeSweepCursor, now time.Time,
) error {
	plan.Supersedes, plan.Observed, plan.Roots = id, now, roots.Digest
	if plan.Compact.Loose != nil {
		plan.Compact.Resume = &compactLooseResume{Next: cursor.Next, PageEnd: cursor.PageEnd}
		plan.Compact.PointerETag = roots.compact.catalog.etag
		plan.Compact.Destination = roots.compact.destination.pointer.Root
	}
	key, raw, err := r.encodePlan(plan)
	if err != nil {
		return err
	}
	return r.fenced(ctx, base, func(call context.Context) error {
		if err := r.reservePlan(key, uint64(len(raw)), stockReclamation); err != nil {
			return err
		}
		if err := r.readbackCompactMetadata(call, key, raw, r.planLimit()); err != nil {
			return err
		}
		fence := roots.compact.fence
		state := fence.state
		proof := *state.Compact
		proof.Committed = append([]compactProofProgress(nil), proof.Committed...)
		entry := findCompactProgress(&proof, progress)
		if entry == nil {
			return ErrS3CatalogCoverage
		}
		entry.Plan, entry.Obsolete = strings.TrimPrefix(key, r.planPrefix), id
		state.Compact = &proof
		return fence.update(call, state)
	})
}

func (r *IntakeReclaimer) verifyCompactRemainder(ctx context.Context, plan intakeDeletePlan, cursor intakeSweepCursor) error {
	keys := plan.Keys
	next := cursor.Next
	if cursor.PageEnd != 0 {
		if err := r.verifyCompactPage(ctx, keys[next:cursor.PageEnd], true); err != nil {
			return err
		}
		next = cursor.PageEnd
	}
	if plan.Compact.Loose == nil || len(keys)-next <= retentionDeleteBatch {
		return r.verifyCompactPage(ctx, keys[next:], false)
	}
	group, work := errgroup.WithContext(ctx)
	group.SetLimit(maxS3Uploads)
	for page := range slices.Chunk(keys[next:], retentionDeleteBatch) {
		if work.Err() != nil {
			break
		}
		group.Go(func() error { return r.verifyCompactPage(work, page, false) })
	}
	return errors.Join(group.Wait(), ctx.Err())
}

func (r *IntakeReclaimer) verifyCompactPage(ctx context.Context, keys []intakeDeleteKey, attempted bool) error {
	return verifyRetentionPage(ctx, r.retentionKeyObserver(), keys, attempted)
}

func verifyRetentionPage(ctx context.Context, observe retentionKeyObserver, keys []intakeDeleteKey, attempted bool) error {
	lookup := observe.page(ctx, keys)
	for _, ref := range keys {
		object, err := lookup(ref.Key)
		if attempted && errors.Is(err, fs.ErrNotExist) {
			continue // Only a recorded in-flight page can resume from absence.
		}
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("%w: no attempt for %q", errCompactProofIdentity, ref.Key)
		}
		if err != nil {
			return err
		}
		if aws.ToString(object.ETag) != ref.ETag || aws.ToInt64(object.Size) != int64(ref.Bytes) {
			return fmt.Errorf("%w: %q", errCompactProofIdentity, ref.Key)
		}
	}
	return nil
}

func (r *IntakeReclaimer) quarantineCompactProof(ctx context.Context, key string, cursor intakeSweepCursor, etag string, cause error) error {
	cursor.Abandoned = true
	_, err := r.putCursor(ctx, key+"/cursor", etag, cursor, nil)
	return errors.Join(cause, err)
}

func (r *IntakeReclaimer) fencedCompactFrontier(ctx context.Context, expected IntakeCheckpointFrontier, fn func(context.Context) error) error {
	return r.fenced(ctx, expected.Base, func(call context.Context) error {
		if !sameCompactFrontier(r.lease.checkpoint.IntakeCheckpointFrontier, expected) {
			return ErrIntakeJournalConflict
		}
		return fn(call)
	})
}

func (r *IntakeReclaimer) deleteCompactPage(ctx context.Context, frontier IntakeCheckpointFrontier, key string, plan intakeDeletePlan,
	cursor intakeSweepCursor, etag string, fence *catalogFence, progress compactProofProgress,
) error {
	return r.fencedCompactFrontier(ctx, frontier, func(call context.Context) error {
		end := cursor.PageEnd
		if end == 0 {
			end = r.compactDeletePageEnd(plan, cursor.Next)
			identityErr := r.verifyCompactPage(call, plan.Keys[cursor.Next:end], false)
			if errors.Is(identityErr, errCompactProofIdentity) {
				return r.quarantineCompactProof(call, key, cursor, etag, identityErr)
			}
			if identityErr != nil {
				return identityErr
			}
			state := fence.state
			proof := *state.Compact
			if loose := plan.Compact.Loose; loose != nil {
				if !progress.ProofDone || proof.Complete < plan.After.Through || loose.Last >= frontier.Base.FirstLoose {
					return ErrS3CatalogCoverage
				}
				if proof.LooseClosed < loose.Last {
					proof.LooseClosed = loose.Last
					state.Compact = &proof
					if err := fence.update(call, state); err != nil {
						return err
					}
				}
			} else if !progress.Closed {
				proof.ClosedThrough = max(proof.ClosedThrough, plan.After.Through)
				proof.Committed = slices.Clone(proof.Committed)
				entry := findCompactProgress(&proof, progress)
				if entry == nil {
					return ErrS3CatalogCoverage
				}
				entry.Closed = true
				state.Compact = &proof
				if err := fence.update(call, state); err != nil {
					return err
				}
			}
			cursor.PageEnd, cursor.ResultsFrom, cursor.Results = end, 0, nil
			var err error
			etag, err = r.putCursor(call, key+"/cursor", etag, cursor, nil)
			if err != nil {
				return err
			}
		}
		old := cursor.Next
		outcomes := make([]retirementDeleteOutcome, end-old)
		removed, changed, deleteErr := r.deleteRetentionBatch(call, r.retentionKeyObserver(), plan.Keys[old:end], outcomes)
		cursor.ResultsFrom = old
		cursor.Results = packRetirementOutcomes(outcomes)
		cursor.Next += removed
		if cursor.Next == end {
			cursor.PageEnd = 0
		}
		cursor.Abandoned = changed
		if _, err := r.putCursor(call, key+"/cursor", etag, cursor, nil); err != nil {
			return errors.Join(deleteErr, err)
		}
		for _, ref := range plan.Keys[old:cursor.Next] {
			r.stock.release(ref.Key)
		}
		return deleteErr
	})
}

func (r *IntakeReclaimer) compactDeletePageEnd(plan intakeDeletePlan, next int) int {
	end := min(next+compactDeletePageLimit, len(plan.Keys))
	if plan.Compact.Phase == compactBaseProofs && plan.Before.Base.Through == plan.After.Through &&
		plan.Keys[next].Key == intakeBaseKey(r.checkpoint, r.owner, plan.Before.Base) {
		return next + 1 // Close discovery before its shards.
	}
	if plan.Compact.Loose != nil {
		rank := compactLooseKeyRank(plan.SealSlot, plan.SealManifest, plan.Keys[next].Key)
		for i := next + 1; i < end; i++ {
			if compactLooseKeyRank(plan.SealSlot, plan.SealManifest, plan.Keys[i].Key) != rank {
				return i
			}
		}
	}
	return end
}

func (r *IntakeReclaimer) cleanCompactPlan(ctx context.Context, base IntakeCheckpointBase, progress compactProofProgress, id string, obsolete bool) error {
	key := r.planPrefix + id
	_, etag, err := r.readPlan(ctx, key, id)
	if err := r.cleanCompactPlanMetadata(ctx, base, key, etag, err); err != nil {
		return err
	}
	return r.updateCompactRegistry(ctx, base, func(proof *compactProofRegistry) error {
		entry := findCompactProgress(proof, progress)
		if entry == nil {
			return ErrS3CatalogCoverage
		}
		if obsolete {
			entry.Obsolete = ""
		} else {
			entry.Cleaned++
			entry.Plan = ""
		}
		return nil
	})
}

func (r *IntakeReclaimer) cleanCompactPlanMetadata(ctx context.Context, base IntakeCheckpointBase, key, etag string, err error) error {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		err = r.removeOrphanMetadata(ctx, base, key)
	case err == nil:
		err = r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
			return r.finishPlan(call, base, key, etag, roots.Held)
		})
	}
	if err != nil {
		return err
	}
	for _, candidate := range [...]string{key, key + "/mark", key + "/cursor"} {
		if _, err := r.head(ctx, candidate); !errors.Is(err, fs.ErrNotExist) {
			return errors.Join(ErrS3CatalogCoverage, err) // A held receipt remains charged and registered.
		}
	}
	return nil
}

func (r *IntakeReclaimer) dropFinishedCohort(ctx context.Context, base IntakeCheckpointBase, progress compactProofProgress) error {
	return r.updateCompactRegistry(ctx, base, func(proof *compactProofRegistry) error {
		i := slices.Index(proof.Committed, progress)
		if i < 0 || !progress.Done {
			return ErrS3CatalogCoverage
		}
		proof.Committed = slices.Delete(proof.Committed, i, i+1)
		return nil
	})
}

// A failed registry CAS can strand an immutable draft. With no registered
// cohort, only exact authenticated compact metadata can be collected here.
// A child's existence can never authorize a deletion of a proof object.
func (r *IntakeReclaimer) sweepCompactMetadata(ctx context.Context, base IntakeCheckpointBase) error {
	for _, lane := range []struct {
		prefix string
		cursor *string
		cohort bool
	}{
		{r.compact.cohortBase, &r.compact.orphanCohort, true},
		{r.planPrefix, &r.compact.orphanPlan, false},
	} {
		var visited int
		removed := false
		err := r.list(ctx, lane.prefix, *lane.cursor, func(obj types.Object) (bool, error) {
			key := aws.ToString(obj.Key)
			id, suffix, _ := strings.Cut(strings.TrimPrefix(key, lane.prefix), "/")
			if validRetentionDigest(id) {
				var err error
				removed, err = r.cleanCompactOrphan(ctx, base, key, id, suffix, lane.cohort)
				if err != nil {
					return false, err
				}
			}
			*lane.cursor = key
			visited++
			return !removed && visited < 32, nil
		})
		if err != nil || removed {
			return err
		}
		if visited < 32 {
			*lane.cursor = ""
		}
	}
	return nil
}

func (r *IntakeReclaimer) cleanCompactOrphan(ctx context.Context, base IntakeCheckpointBase, key, id, suffix string, cohort bool) (bool, error) {
	var tag string
	var err error
	parent := r.planPrefix + id
	switch {
	case cohort && suffix == "":
		_, _, tag, err = r.readCompactEntry(ctx, id)
	case !cohort && suffix == "":
		// A namespace can retain earlier v1 evidence. Its metadata belongs
		// to the legacy path and stays charged here.
		raw, _, readErr := r.read(ctx, key, r.planLimit())
		var schema struct{ Version int }
		if readErr != nil || json.Unmarshal(raw, &schema) != nil || schema.Version != 3 {
			return false, readErr
		}
		_, tag, err = r.readPlan(ctx, key, id)
	case !cohort && (suffix == "mark" || suffix == "cursor"):
		if _, err := r.head(ctx, parent); !errors.Is(err, fs.ErrNotExist) {
			return false, err
		}
		raw, etag, err := r.read(ctx, key, max(r.markLimit(), retentionCursorLimit))
		if err != nil {
			return false, err
		}
		if suffix == "mark" {
			var mark intakeDeleteMark
			if catalogJSON(raw, &mark) != nil || mark.Plan != id || mark.Compact == nil ||
				mark.Compact.Version != 3 || mark.Compact.Scope != r.binding {
				return false, nil
			}
		} else {
			var cursor intakeSweepCursor
			if catalogJSON(raw, &cursor) != nil || cursor.Version != 3 {
				return false, nil
			}
		}
		tag = etag
	default:
		return false, nil
	}
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var removed bool
	err = r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
		proof := roots.compact.fence.state.Compact
		if proof.Pending != "" || len(proof.Committed) != 0 {
			return ErrS3CatalogCoverage
		}
		if _, held := roots.Held[key]; held {
			return nil
		}
		return r.fenced(call, base, func(call context.Context) error {
			if suffix != "" {
				if _, err := r.head(call, parent); !errors.Is(err, fs.ErrNotExist) {
					return err
				}
			}
			if err := r.deleteMetadata(call, key, tag); err != nil {
				return err
			}
			removed = true
			return nil
		})
	})
	return removed, err
}
