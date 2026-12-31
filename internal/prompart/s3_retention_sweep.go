package prompart

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

const retentionDeleteBatch = 16

type intakeSweepCursor struct {
	BlockedAt time.Time
	Next      int
	Abandoned bool
	PageEnd   int `json:",omitempty"`
	Version   int `json:",omitempty"` // Compact proof cursor schema.
}

type intakeDeleteMark struct {
	Plan    string
	At      time.Time
	Compact *compactDeleteMark `json:",omitempty"`
}

// Sweep verifies the current recovery base, then revisits exact immutable
// plans. verify must authenticate the image, its scope and its committed seal.
func (r *IntakeReclaimer) Sweep(ctx context.Context, verify func(context.Context, IntakeCheckpointBase) (v2part.Digest, error)) error {
	r.sweepMu.Lock()
	defer r.sweepMu.Unlock()
	if r.managedExpiry != nil {
		return r.sweepManagedCompactExpiry(ctx, verify, false)
	}
	if r.compact != nil {
		ctx, cancel := context.WithTimeout(ctx, compactSweepTime)
		defer cancel()
		_, err := r.sweepCompactProofStep(ctx, verify)
		return err
	}
	f := r.lease.CheckpointFrontier()
	if err := r.verifyBucket(ctx); err != nil {
		return err
	}
	now, _, err := r.observeOwner(ctx)
	if err != nil {
		return err
	}
	// Check the catalog before attempting to remove even draft metadata.
	// The guard can stage a rebase from a legacy base, but that base cannot
	// authorize a managed sweep until its successor has committed.
	if err := r.withRoots(ctx, func(_ context.Context, roots IntakeRetentionRoots) error {
		if roots.Catalog != (IntakeCatalogAnchor{}) && f.Base.Catalog == (IntakeCatalogAnchor{}) {
			return fmt.Errorf("%w: the committed base has no catalog anchor", ErrS3CatalogCoverage)
		}
		return nil
	}); err != nil {
		return err
	}
	var seal v2part.Digest
	var sweepErr error
	var visited int
	err = r.list(ctx, r.planPrefix, r.expiryCursor, func(obj types.Object) (more bool, err error) {
		key := aws.ToString(obj.Key)
		if r.expiryCatalog != "" {
			if visited == catalogExpirySweepKeys {
				return false, nil
			}
			visited++
			defer func() {
				if err == nil {
					r.expiryCursor = key
				}
			}()
		}
		id := strings.TrimPrefix(key, r.planPrefix)
		if digest, child, found := strings.Cut(id, "/"); found && validRetentionDigest(digest) &&
			(child == "cursor" || child == "mark") {
			return true, r.removeOrphanMetadata(ctx, f.Base, r.planPrefix+digest)
		}
		if !validRetentionDigest(id) {
			return true, nil
		}
		plan, planETag, err := r.readPlan(ctx, key, id)
		if err != nil {
			return false, err
		}
		if plan.Expiry != nil {
			// A draft can outlive a crash before either CAS. The current
			// catalog and the owner extent must both attest its omission.
			err := r.sweepPlan(ctx, f.Base, key, planETag, plan, now)
			if errors.Is(err, ErrIntakeFenced) || ctx.Err() != nil {
				return false, err
			}
			if err != nil {
				sweepErr = errors.Join(sweepErr, fmt.Errorf("sweep catalog expiry plan %s: %w", id, err))
			}
			return true, nil
		}
		if !plan.committed(f.Base) {
			return true, r.discardUncommitted(ctx, f.Base, key, planETag, plan)
		}
		if seal == (v2part.Digest{}) {
			seal, err = verify(ctx, f.Base)
			if err != nil || seal == (v2part.Digest{}) {
				return false, errors.Join(err, errors.New("S3 retention could not verify current base and seal"))
			}
		}
		if f.Base.Through == plan.After.Through && seal != plan.Seal {
			return false, errors.New("S3 retention plan differs from the committed seal")
		}
		err = r.sweepPlan(ctx, f.Base, key, planETag, plan, now)
		if errors.Is(err, ErrIntakeFenced) || ctx.Err() != nil {
			return false, err
		}
		if err != nil {
			// A denied key must not hide independent batches.
			sweepErr = errors.Join(sweepErr, fmt.Errorf("sweep plan %s: %w", id, err))
		}
		return true, nil
	})
	if err == nil && visited < catalogExpirySweepKeys {
		r.expiryCursor = ""
	}
	return errors.Join(sweepErr, err)
}

func (plan intakeDeletePlan) committed(base IntakeCheckpointBase) bool {
	if base.Through < plan.After.Through || plan.SealSlot != "" && base.FirstLoose < plan.After.FirstLoose {
		return false
	}
	if base.Through > plan.After.Through || base == plan.After {
		return true
	}
	// The separate seal CAS may have changed the binding of this exact
	// full image after a proof draft was committed.
	return base.FirstLoose >= plan.After.FirstLoose && base.FirstLoose != 0 &&
		base.Digest == plan.After.Digest && base.Link == plan.After.Link
}

func (r *IntakeReclaimer) discardUncommitted(ctx context.Context, base IntakeCheckpointBase, key, planETag string, plan intakeDeletePlan) error {
	mark, cursor, etag, err := r.readProgress(ctx, key, plan)
	if err != nil {
		return err
	}
	if etag != "" {
		// If a root that used to cover this mark rolled back, preserve
		// its evidence without lending it to a future generation.
		if !mark.At.IsZero() && !cursor.Abandoned {
			return r.fenced(ctx, base, func(call context.Context) error {
				cursor.Abandoned = true
				_, err := r.putCursor(call, key+"/cursor", etag, cursor, nil)
				return err
			})
		}
		return nil
	}
	if plan.Epoch == r.lease.CheckpointEpoch() {
		return nil // The current owner may still publish this draft's target.
	}
	return r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
		return r.finishPlan(call, base, key, planETag, roots.Held)
	})
}

func (r *IntakeReclaimer) readPlan(ctx context.Context, key, id string) (intakeDeletePlan, string, error) {
	var plan intakeDeletePlan
	raw, etag, err := r.read(ctx, key, r.planLimit())
	if err != nil {
		return plan, "", err
	}
	digest := sha256.Sum256(raw)
	version := 0
	if r.compact != nil || r.managedExpiry != nil {
		version = 3
	}
	decodeErr := decodeProofProgress(raw, &plan, version)
	if etag == "" || hex.EncodeToString(digest[:]) != id || decodeErr != nil || !r.validPlan(plan) {
		return plan, "", errors.New("corrupt S3 proof deletion plan")
	}
	return plan, etag, nil
}

func (r *IntakeReclaimer) sweepPlan(ctx context.Context, base IntakeCheckpointBase, key, planETag string, plan intakeDeletePlan, now time.Time) error {
	mark, cursor, etag, err := r.readProgress(ctx, key, plan)
	if err != nil {
		return err
	}
	// A prior cursor PUT may have persisted even though its response was
	// lost. Its verified prefix can return credit without another delete.
	for _, ref := range plan.Keys[:cursor.Next] {
		r.stock.release(ref.Key)
	}
	if cursor.Next == len(plan.Keys) {
		return r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
			return r.finishPlan(call, base, key, planETag, roots.Held)
		})
	}
	if cursor.Abandoned {
		if cursor.BlockedAt.IsZero() {
			return nil // A changed identity cannot be authorized by the old proof.
		}
		return r.remarkBlockedPlan(ctx, base, key, planETag, plan, cursor)
	}
	if mark.At.IsZero() {
		return r.withRoots(ctx, func(guarded context.Context, roots IntakeRetentionRoots) error {
			if plan.Expiry != nil && roots.expiry != nil && roots.expiry.superseded(*plan.Expiry) {
				return r.finishPlan(guarded, base, key, planETag, roots.Held)
			}
			if plan.Expiry != nil && retentionPlanBlocked(base, plan, roots) {
				return nil // Begin grace after the recovery root and holds retire.
			}
			if !retentionPlanCovered(base, plan, roots) {
				return ErrS3CatalogCoverage
			}
			return r.activateMark(guarded, base, key, etag, plan.Observed)
		})
	}
	grace := max(plan.Grace, intakeRetentionMinimumGrace+r.timeout)
	if now.Before(mark.At.Add(grace)) {
		return nil
	}
	return r.withRoots(ctx, func(guarded context.Context, roots IntakeRetentionRoots) error {
		return r.fenced(guarded, base, func(call context.Context) error {
			if retentionPlanBlocked(base, plan, roots) {
				cursor.Abandoned, cursor.BlockedAt = true, now
				_, err := r.putCursor(call, key+"/cursor", etag, cursor, nil)
				return err
			}
			end := min(cursor.Next+retentionDeleteBatch, len(plan.Keys))
			removed, changed, deleteErr := r.deleteBatch(call, plan.Keys[cursor.Next:end])
			if removed != 0 || changed {
				old := cursor.Next
				cursor.Next += removed
				cursor.Abandoned = changed
				if _, err := r.putCursor(call, key+"/cursor", etag, cursor, nil); err != nil {
					return errors.Join(deleteErr, err)
				}
				for _, ref := range plan.Keys[old:cursor.Next] {
					r.stock.release(ref.Key)
				}
			}
			return deleteErr
		})
	})
}

func (r *IntakeReclaimer) activateMark(ctx context.Context, base IntakeCheckpointBase, key, etag string, prior time.Time) error {
	return r.fenced(ctx, base, func(call context.Context) error {
		// A lost initial response leaves only an empty cursor. Timestamp
		// a fresh conditional PUT and wait from that later receipt.
		var observed time.Time
		if _, err := r.putCursor(call, key+"/cursor", etag, intakeSweepCursor{}, &observed); err != nil {
			return err
		}
		mark := intakeDeleteMark{Plan: strings.TrimPrefix(key, r.planPrefix), At: maxS3Time(observed, prior)}
		raw, err := json.Marshal(mark)
		if err != nil {
			return err
		}
		return r.putImmutable(call, key+"/mark", raw, retentionMarkLimit)
	})
}

func retentionPlanCovered(base IntakeCheckpointBase, plan intakeDeletePlan, roots IntakeRetentionRoots) bool {
	if plan.Expiry != nil {
		return roots.expiry != nil && roots.expiry.covers(*plan.Expiry)
	}
	return roots.CatalogThrough >= base.Through &&
		(plan.SealSlot == "" || base.FirstLoose >= plan.After.FirstLoose &&
			roots.Catalog.Scope == plan.After.Catalog.Scope && roots.SealThrough >= plan.After.Through)
}

func retentionPlanBlocked(base IntakeCheckpointBase, plan intakeDeletePlan, roots IntakeRetentionRoots) bool {
	if !retentionPlanCovered(base, plan, roots) {
		return true
	}
	if plan.Expiry != nil && roots.expiry.pins(*plan.Expiry) {
		return true
	}
	if plan.SealSlot != "" {
		_, slot := roots.Held[plan.SealSlot]
		_, manifest := roots.Held[plan.SealManifest]
		if slot || manifest {
			return true
		}
	}
	for _, ref := range plan.Keys {
		if _, held := roots.Held[ref.Key]; held {
			return true
		}
	}
	return false
}

func (r *IntakeReclaimer) remarkBlockedPlan(ctx context.Context, base IntakeCheckpointBase, key, planETag string, plan intakeDeletePlan, cursor intakeSweepCursor) error {
	return r.withRoots(ctx, func(guarded context.Context, roots IntakeRetentionRoots) error {
		if retentionPlanBlocked(base, plan, roots) {
			return nil
		}
		// The abandoned mark never authorizes another delete. A new
		// plan can cover only its unresolved keys and needs fresh grace.
		plan.Keys = plan.Keys[cursor.Next:]
		plan.Supersedes = strings.TrimPrefix(key, r.planPrefix)
		plan.Observed = cursor.BlockedAt
		if plan.Expiry == nil {
			plan.Roots = roots.Digest
		}
		if err := r.writePlan(guarded, base, plan); err != nil {
			return err
		}
		return r.finishPlan(guarded, base, key, planETag, roots.Held)
	})
}

func maxS3Time(a, b time.Time) time.Time {
	if a.Before(b) {
		return b
	}
	return a
}

func (r *IntakeReclaimer) readProgress(ctx context.Context, key string, plan intakeDeletePlan) (intakeDeleteMark, intakeSweepCursor, string, error) {
	var mark intakeDeleteMark
	var cursor intakeSweepCursor
	version := 0
	if plan.Compact != nil || r.managedExpiry != nil {
		version = 3
	}
	raw, _, err := r.read(ctx, key+"/mark", r.markLimit())
	if err == nil {
		if decodeProofProgress(raw, &mark, version) != nil || mark.Plan != strings.TrimPrefix(key, r.planPrefix) ||
			mark.At.IsZero() || mark.At.Before(plan.Observed) || (mark.Compact != nil) != (version == 3) {
			return mark, cursor, "", errors.New("corrupt S3 proof deletion mark")
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return mark, cursor, "", err
	}
	var initial intakeSweepCursor
	if plan.Compact != nil && plan.Compact.Resume != nil {
		initial.Next, initial.PageEnd = plan.Compact.Resume.Next, plan.Compact.Resume.PageEnd
	}
	raw, etag, err := r.read(ctx, key+"/cursor", retentionCursorLimit)
	if errors.Is(err, fs.ErrNotExist) && mark.At.IsZero() {
		return mark, initial, "", nil
	}
	if err != nil {
		return mark, cursor, "", err
	}
	if etag == "" || decodeProofProgress(raw, &cursor, version) != nil || cursor.Next < 0 || cursor.Version != version ||
		cursor.Next > len(plan.Keys) || mark.At.IsZero() && (cursor.Next != initial.Next || cursor.Abandoned && version == 0 || cursor.PageEnd != initial.PageEnd) ||
		cursor.PageEnd != 0 && (version != 3 || cursor.PageEnd <= cursor.Next ||
			cursor.PageEnd > len(plan.Keys) || cursor.PageEnd-cursor.Next > retentionDeleteBatch) ||
		!cursor.BlockedAt.IsZero() && (!cursor.Abandoned || cursor.BlockedAt.Before(mark.At)) {
		return mark, cursor, "", errors.New("corrupt S3 proof deletion cursor")
	}
	return mark, cursor, etag, nil
}

func decodeProofProgress[T any](raw []byte, out *T, version int) error {
	if version == 3 {
		return catalogJSON(raw, out)
	}
	return json.Unmarshal(raw, out)
}

func (r *IntakeReclaimer) putCursor(ctx context.Context, key, etag string, cursor intakeSweepCursor, observed *time.Time) (string, error) {
	if r.compact != nil || r.managedExpiry != nil {
		if err := checkCatalogFence(ctx, r.lease.journal.timeout); err != nil {
			return "", err
		}
		cursor.Version = 3
	}
	raw, err := json.Marshal(cursor)
	if err != nil {
		return "", err
	}
	j := r.lease.journal
	call, cancel := context.WithTimeout(ctx, j.timeout)
	defer cancel()
	return j.putObserved(call, strings.TrimPrefix(key, j.base), etag, raw, observed)
}

// fenced forces a fresh owner CAS. An earlier proof or matching owner ID
// alone is insufficient to delete. Keep this claim serialized with writes,
// rebase and release for the bounded batch.
func (r *IntakeReclaimer) fenced(ctx context.Context, expected IntakeCheckpointBase, fn func(context.Context) error) error {
	l := r.lease
	c := l.checkpoint
	c.mu.Lock()
	defer c.mu.Unlock()
	if r.closed || l.elapsed() >= intakeLeaseSafe {
		return ErrIntakeFenced
	}
	if err := checkCatalogFence(ctx, l.journal.timeout); err != nil {
		return err
	}
	if c.Base != expected {
		return errors.New("S3 retention base advanced during verification")
	}
	call, cancel := context.WithTimeout(ctx, min(l.journal.timeout, intakeLeaseSafe-l.elapsed()))
	err := l.update(call, "active")
	cancel()
	if intakePrecondition(err) {
		return errors.Join(ErrIntakeFenced, err)
	}
	if err != nil {
		return err
	}
	call, cancel = context.WithTimeout(ctx, intakeLeaseSafe-l.elapsed())
	defer cancel()
	return fn(call)
}

// deleteBatch deletes only the recorded key and ETag pairs. The response is
// advisory: even a successful or missing entry returns no credit until a fresh
// observation proves absence. A journal retry can never reuse an ordinal at or below F.
func (r *IntakeReclaimer) deleteBatch(ctx context.Context, keys []intakeDeleteKey) (removed int, changed bool, err error) {
	return r.deleteRetentionBatch(ctx, r.retentionKeyObserver(), keys)
}

func (r *IntakeReclaimer) deleteRetentionBatch(ctx context.Context, observe retentionKeyObserver, keys []intakeDeleteKey,
) (removed int, changed bool, err error) {
	strict := r.compact != nil || r.managedExpiry != nil
	objects := make([]types.ObjectIdentifier, 0, len(keys))
	lookup := observe.page(ctx, keys)
	for _, ref := range keys {
		object, err := lookup(ref.Key)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return 0, false, err
		}
		if aws.ToString(object.ETag) != ref.ETag || aws.ToInt64(object.Size) != int64(ref.Bytes) {
			return 0, true, fmt.Errorf("marked S3 object %q changed", ref.Key)
		}
		objects = append(objects, types.ObjectIdentifier{Key: aws.String(ref.Key), ETag: aws.String(ref.ETag)})
	}
	if len(objects) == 0 {
		return len(keys), false, nil
	}
	client, bucket, timeout := observe.client, observe.bucket, observe.timeout
	if r.lease.elapsed()+timeout >= intakeLeaseSafe {
		return 0, false, ErrIntakeFenced
	}
	if err := checkCatalogFence(ctx, timeout); err != nil {
		return 0, false, err
	}
	call, cancel := context.WithTimeout(ctx, timeout)
	out, deleteErr := client.DeleteObjects(call, &s3.DeleteObjectsInput{
		Bucket: &bucket, Delete: &types.Delete{Objects: objects},
	})
	cancel()
	if strict && intakePrecondition(deleteErr) {
		changed = true
	}
	if out != nil && len(out.Errors) != 0 {
		failed := out.Errors[0]
		if strict {
			for _, failure := range out.Errors {
				switch aws.ToString(failure.Code) {
				case "PreconditionFailed", "ConditionalRequestConflict", "409", "412":
					changed = true
				}
			}
		}
		deleteErr = errors.Join(deleteErr, fmt.Errorf("S3 rejected deletion of %q: %s", aws.ToString(failed.Key), aws.ToString(failed.Code)))
	}
	lookup = observe.page(ctx, keys)
	for i, ref := range keys {
		object, err := lookup(ref.Key)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			if i == removed {
				removed++
			}
		case err != nil:
			return removed, changed, errors.Join(deleteErr, err)
		case aws.ToString(object.ETag) != ref.ETag || aws.ToInt64(object.Size) != int64(ref.Bytes):
			changed = true
			deleteErr = errors.Join(deleteErr, fmt.Errorf("marked S3 object %q changed", ref.Key))
		default:
			deleteErr = errors.Join(deleteErr, fmt.Errorf("marked S3 object %q still exists", ref.Key))
		}
	}
	if removed == len(keys) && !(strict && changed) {
		return removed, false, nil
	}
	return removed, changed, deleteErr
}

// The plan must disappear before its receipt and cursor. A crash can
// leave an orphan child, which never authorizes deletion on its own.
func (r *IntakeReclaimer) finishPlan(ctx context.Context, base IntakeCheckpointBase, key, etag string, held map[string]struct{}) error {
	if _, pinned := held[key]; pinned {
		return nil
	}
	return r.fenced(ctx, base, func(call context.Context) error {
		if err := r.deleteMetadata(call, key, etag); err != nil {
			return err
		}
		for _, suffix := range [...]string{"/mark", "/cursor"} {
			if err := r.deleteChild(call, key+suffix, held); err != nil {
				return err
			}
		}
		return nil
	})
}

func (r *IntakeReclaimer) removeOrphanMetadata(ctx context.Context, base IntakeCheckpointBase, parent string) error {
	_, err := r.head(ctx, parent)
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return r.withRoots(ctx, func(guarded context.Context, roots IntakeRetentionRoots) error {
		return r.fenced(guarded, base, func(call context.Context) error {
			if _, err := r.head(call, parent); !errors.Is(err, fs.ErrNotExist) {
				return err
			}
			r.stock.release(parent)
			return errors.Join(r.deleteChild(call, parent+"/mark", roots.Held), r.deleteChild(call, parent+"/cursor", roots.Held))
		})
	})
}

func (r *IntakeReclaimer) deleteChild(ctx context.Context, key string, held map[string]struct{}) error {
	if _, pinned := held[key]; pinned {
		return nil
	}
	object, err := r.head(ctx, key)
	if errors.Is(err, fs.ErrNotExist) {
		r.stock.release(key)
		return nil
	}
	if err != nil {
		return err
	}
	return r.deleteMetadata(ctx, key, aws.ToString(object.ETag))
}

func (r *IntakeReclaimer) deleteMetadata(ctx context.Context, key, etag string) error {
	if etag == "" {
		return errors.New("S3 retention metadata lacks ETag")
	}
	j := r.lease.journal
	if r.lease.elapsed()+j.timeout >= intakeLeaseSafe {
		return ErrIntakeFenced
	}
	if err := checkCatalogFence(ctx, j.timeout); err != nil {
		return err
	}
	call, cancel := context.WithTimeout(ctx, j.timeout)
	_, err := j.client.DeleteObject(call, &s3.DeleteObjectInput{Bucket: &j.bucket, Key: &key, IfMatch: &etag})
	cancel()
	if _, readErr := r.head(ctx, key); !errors.Is(readErr, fs.ErrNotExist) {
		return errors.Join(err, readErr, fmt.Errorf("S3 retention metadata %q still charged", key))
	}
	r.stock.release(key)
	return nil
}
