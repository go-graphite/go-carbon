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
	"github.com/go-graphite/go-carbon/internal/v2part"
)

type compactDeleteMark struct {
	Version    int
	Cohort     string
	Scope      v2part.Digest
	HoldSerial uint64
}

var errCompactProofIdentity = errors.New("compact proof object missing or replaced")

func (r *IntakeReclaimer) sweepCompactProofs(ctx context.Context, verify func(context.Context, IntakeCheckpointBase) (v2part.Digest, error)) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if err := r.verifyBucket(ctx); err != nil {
		return err
	}
	if err := r.reconcileCompactPending(ctx, false); err != nil {
		return err
	}
	f := r.lease.CheckpointFrontier()
	receipt, err := r.compact.publisher.source.readCatalogState(ctx, r.compact.prefix)
	if err != nil {
		return err
	}
	state := receipt.state.Compact
	if state == nil || !state.Ready || state.ReadOnly || state.Binding != r.binding || state.Base != f.Base {
		return ErrS3CatalogCoverage
	}
	if len(state.Committed) == 0 {
		if state.Pending != "" {
			return nil
		}
		return r.sweepCompactMetadata(ctx, f.Base)
	}
	progress := state.Committed[0]
	cohort, etag, err := r.readCompactCohort(ctx, progress.Cohort)
	if errors.Is(err, fs.ErrNotExist) && progress.Done {
		return r.dropFinishedCohort(ctx, f.Base, progress)
	}
	if err != nil {
		return err
	}
	if progress.Done {
		if err := r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
			return r.removeCompactCohort(call, f.Base, progress.Cohort, etag, roots.Held)
		}); err != nil {
			return err
		}
		return r.dropFinishedCohort(ctx, f.Base, progress)
	}
	if progress.Predecessor != cohort.Before.Base ||
		f.Base.Through < cohort.After.Through || f.Base.Catalog.Scope != cohort.After.Catalog.Scope ||
		f.Base.Catalog.Through < cohort.After.Catalog.Through || f.Base == cohort.Before.Base ||
		progress.Next > len(cohort.Children) {
		return ErrS3CatalogCoverage
	}
	if progress.Obsolete != "" {
		return r.cleanCompactPlan(ctx, f.Base, progress, progress.Obsolete, true)
	}
	if progress.Cleaned < progress.Next {
		id := progress.Plan
		if id == "" {
			id = cohort.Children[progress.Cleaned].Plan
		}
		return r.cleanCompactPlan(ctx, f.Base, progress, id, false)
	}
	if progress.Next == len(cohort.Children) {
		return r.updateCompactRegistry(ctx, f.Base, func(proof *compactProofRegistry) error {
			if !sameCompactProgress(proof, progress) {
				return ErrS3CatalogCoverage
			}
			proof.Complete = max(proof.Complete, cohort.After.Through)
			proof.Committed[0].Done = true
			return nil
		})
	}
	// The receipt authorizes only this specific descendant. Validate
	// recovery, including the live journal/loose tail, without the fence.
	source := r.compact.publisher.catalogReadback()
	current, err := source.committedCatalogMode(ctx, r.compact.prefix, r.compact.publisher.prefix, true)
	if err != nil {
		return err
	}
	seal, err := verify(ctx, f.Base)
	if err != nil {
		return err
	}
	if seal == (v2part.Digest{}) || f.Base.Through == cohort.After.Through && cohort.Seal != seal {
		return ErrS3CatalogCoverage
	}
	id := progress.Plan
	if id == "" {
		id = cohort.Children[progress.Next].Plan
	}
	plan, _, err := r.readCompactChild(ctx, cohort, progress.Next, id)
	if err != nil {
		return err
	}
	key := r.planPrefix + id
	mark, cursor, cursorETag, err := r.readProgress(ctx, key, plan)
	if err != nil {
		return err
	}
	if mark.Compact != nil && (mark.Compact.Version != 3 || mark.Compact.Scope != r.binding || mark.Compact.Cohort != progress.Cohort) {
		return ErrS3Corrupt
	}
	if cursor.Abandoned {
		return ErrS3CatalogCoverage // Preserve the receipt for the quarantined identity.
	}
	for _, ref := range plan.Keys[:cursor.Next] {
		r.stock.release(ref.Key)
	}
	if cursor.Next == len(plan.Keys) {
		return r.updateCompactRegistry(ctx, f.Base, func(proof *compactProofRegistry) error {
			if !sameCompactProgress(proof, progress) {
				return ErrS3CatalogCoverage
			}
			proof.Committed[0].Next++
			return nil
		})
	}
	now, _, err := r.observeOwner(ctx)
	if err != nil {
		return err
	}
	if now.Before(progress.Committed) || now.Before(mark.At) {
		return ErrS3CatalogCoverage
	}
	// Identity validation can read a whole bounded plan. Do it before
	// acquiring the owner mutex, then check each page again before DELETE.
	var identityErr error
	if mark.At.IsZero() {
		identityErr = r.verifyCompactPage(ctx, plan.Keys, false)
		if identityErr != nil && !errors.Is(identityErr, errCompactProofIdentity) {
			return identityErr
		}
	}
	verifiedRoots := func(roots IntakeRetentionRoots) bool {
		proof := roots.compact.fence.state.Compact
		return sameCompactProgress(proof, progress) && proof.Base == f.Base &&
			roots.compact.catalog.etag == current.etag && roots.compact.catalog.pointer.Root == current.pointer.Root &&
			r.compactClockAgrees(now, roots.compact.receipt.now) && roots.Catalog.Through >= f.Base.Catalog.Through
	}
	var waiting bool
	err = r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
		proof := roots.compact.fence.state.Compact
		if !verifiedRoots(roots) {
			return ErrS3CatalogCoverage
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
			return r.activateCompactMark(call, f, key, cursorETag, progress, plan, proof.HoldSerial, now)
		}
		held := compactPlanHeld(r.checkpoint, plan, roots.Held)
		// Once this plan has issued a page, the registry has closed
		// its proof keys to new holds. Unrelated holds can still change
		// the registry and do not require re-marking that closed page.
		if cursor.Next == 0 && cursor.PageEnd == 0 && mark.Compact.HoldSerial != proof.HoldSerial {
			if held {
				waiting = true
				return nil
			}
			return r.replaceCompactMark(call, f.Base, roots, progress, id, plan, now)
		}
		grace := max(plan.Grace, proof.Grace, intakeRetentionMinimumGrace+r.timeout)
		if held || now.Before(mark.At.Add(grace)) || roots.compact.receipt.now.Before(mark.At.Add(grace)) {
			waiting = true
			return nil
		}
		if err := r.verifyBucket(call); err != nil {
			return err
		}
		return r.deleteCompactPage(call, f, key, plan, cursor, cursorETag, roots.compact.fence)
	})
	if err != nil || !waiting || progress.Next+1 == len(cohort.Children) {
		return err
	}
	// Only the next unfinished child can dispatch DELETE. Independently
	// mark one later child while that child waits, so grace overlaps.
	return r.primeCompactMark(ctx, f, cohort, progress, now, verifiedRoots)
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
	if err := r.verifyCompactPage(ctx, plan.Keys, false); err != nil {
		return err
	}
	return r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
		if !verifiedRoots(roots) {
			return ErrS3CatalogCoverage
		}
		if compactPlanHeld(r.checkpoint, plan, roots.compact.active) {
			return nil
		}
		return r.activateCompactMark(call, frontier, key, etag, progress, plan, roots.compact.fence.state.Compact.HoldSerial, now)
	})
}

func sameCompactProgress(proof *compactProofRegistry, expected compactProofProgress) bool {
	return len(proof.Committed) != 0 && proof.Committed[0] == expected
}

func compactPlanHeld(checkpoint string, plan intakeDeletePlan, held map[string]struct{}) bool {
	if plan.Before.Base.Through != 0 {
		if _, ok := held[intakeBaseKey(checkpoint, plan.Owner, plan.Before.Base)]; ok {
			return true // A predecessor image protects its recovery chain and shards.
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
	progress compactProofProgress, plan intakeDeletePlan, holdSerial uint64, prior time.Time,
) error {
	return r.fencedCompactFrontier(ctx, frontier, func(call context.Context) error {
		var observed time.Time
		if _, err := r.putCursor(call, key+"/cursor", etag, intakeSweepCursor{}, &observed); err != nil {
			return err
		}
		if observed.Before(prior) || observed.Before(plan.Observed) || observed.Before(progress.Committed) {
			return ErrS3CatalogCoverage
		}
		mark := intakeDeleteMark{Plan: strings.TrimPrefix(key, r.planPrefix),
			At:      observed,
			Compact: &compactDeleteMark{Version: 3, Cohort: progress.Cohort, Scope: r.binding, HoldSerial: holdSerial}}
		raw, err := json.Marshal(mark)
		if err != nil {
			return err
		}
		return r.readbackCompactMetadata(call, key+"/mark", raw, r.markLimit())
	})
}

func (r *IntakeReclaimer) replaceCompactMark(ctx context.Context, base IntakeCheckpointBase, roots IntakeRetentionRoots,
	progress compactProofProgress, id string, plan intakeDeletePlan, now time.Time,
) error {
	plan.Supersedes, plan.Observed, plan.Roots = id, now, roots.Digest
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
		proof.Committed[0].Plan, proof.Committed[0].Obsolete = strings.TrimPrefix(key, r.planPrefix), id
		state.Compact = &proof
		return fence.update(call, state)
	})
}

func (r *IntakeReclaimer) verifyCompactPage(ctx context.Context, keys []intakeDeleteKey, attempted bool) error {
	for _, ref := range keys {
		object, err := r.head(ctx, ref.Key)
		if attempted && errors.Is(err, fs.ErrNotExist) {
			continue // Only a recorded in-flight page can resume from absence.
		}
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("%w: no attempt for %q", errCompactProofIdentity, ref.Key)
		}
		if err != nil {
			return err
		}
		if aws.ToString(object.ETag) != ref.ETag || aws.ToInt64(object.ContentLength) != int64(ref.Bytes) {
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
	cursor intakeSweepCursor, etag string, fence *catalogFence,
) error {
	return r.fencedCompactFrontier(ctx, frontier, func(call context.Context) error {
		attempted := cursor.PageEnd != 0
		end := cursor.PageEnd
		if !attempted {
			end = min(cursor.Next+retentionDeleteBatch, len(plan.Keys))
		}
		page := plan.Keys[cursor.Next:end]
		if err := r.verifyCompactPage(call, page, attempted); err != nil {
			if errors.Is(err, errCompactProofIdentity) {
				return r.quarantineCompactProof(call, key, cursor, etag, err)
			}
			return err
		}
		if !attempted {
			state := fence.state
			if !state.Compact.Committed[0].Closed {
				proof := *state.Compact
				proof.ClosedThrough = max(proof.ClosedThrough, plan.After.Through)
				proof.Committed = slices.Clone(proof.Committed)
				proof.Committed[0].Closed = true
				state.Compact = &proof
				if err := fence.update(call, state); err != nil {
					return err
				}
			}
			cursor.PageEnd = end
			var err error
			etag, err = r.putCursor(call, key+"/cursor", etag, cursor, nil)
			if err != nil {
				return err
			}
		}
		removed, changed, deleteErr := r.deleteBatch(call, page)
		if removed == 0 && !changed {
			return deleteErr
		}
		old := cursor.Next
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

func (r *IntakeReclaimer) cleanCompactPlan(ctx context.Context, base IntakeCheckpointBase, progress compactProofProgress, id string, obsolete bool) error {
	key := r.planPrefix + id
	_, etag, err := r.readPlan(ctx, key, id)
	if err := r.cleanCompactPlanMetadata(ctx, base, key, etag, err); err != nil {
		return err
	}
	return r.updateCompactRegistry(ctx, base, func(proof *compactProofRegistry) error {
		if !sameCompactProgress(proof, progress) {
			return ErrS3CatalogCoverage
		}
		if obsolete {
			proof.Committed[0].Obsolete = ""
		} else {
			proof.Committed[0].Cleaned++
			proof.Committed[0].Plan = ""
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
		if !sameCompactProgress(proof, progress) || !progress.Done {
			return ErrS3CatalogCoverage
		}
		proof.Committed = proof.Committed[1:]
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
		_, tag, err = r.readCompactCohort(ctx, id)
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
