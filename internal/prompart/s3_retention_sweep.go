package prompart

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"golang.org/x/sync/errgroup"
)

const retentionDeleteBatch = 16

type intakeSweepCursor struct {
	BlockedAt   time.Time
	Next        int
	Abandoned   bool
	PageEnd     int    `json:",omitempty"`
	ResultsFrom int    `json:",omitempty"`
	Results     []byte `json:",omitempty"` // Two bits per response outcome, in plan order.
	Version     int    `json:",omitempty"` // Compact proof cursor schema.
}

type intakeDeleteMark struct {
	Plan    string
	At      time.Time
	Compact *compactDeleteMark `json:",omitempty"`
}

func (plan intakeDeletePlan) expiryDeleteBatch() int {
	if plan.Expiry != nil && plan.Expiry.Replacement != "" {
		return compactDeletePageLimit
	}
	return retentionDeleteBatch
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
			cursor.PageEnd > len(plan.Keys) || plan.Compact == nil && cursor.PageEnd-cursor.Next > plan.expiryDeleteBatch() ||
			plan.Compact != nil && cursor.PageEnd > r.compactDeletePageEnd(plan, cursor.Next)) ||
		len(cursor.Results) != 0 && (plan.Compact == nil || cursor.ResultsFrom < 0 || cursor.ResultsFrom > cursor.Next ||
			len(cursor.Results) > (compactDeletePageLimit+3)/4 ||
			len(cursor.Results) != (max(cursor.PageEnd, cursor.Next)-cursor.ResultsFrom+3)/4) ||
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
	return r.deleteRetentionBatch(ctx, r.retentionKeyObserver(), keys, nil)
}

type retirementDeleteOutcome byte

const (
	retirementDeleteError retirementDeleteOutcome = iota
	retirementDeleted
	retirementAlreadyAbsent
	retirementPreconditionFailed
)

func packRetirementOutcomes(outcomes []retirementDeleteOutcome) []byte {
	packed := make([]byte, (len(outcomes)+3)/4)
	for i, outcome := range outcomes {
		packed[i/4] |= byte(outcome) << (2 * (i % 4))
	}
	return packed
}

func (r *IntakeReclaimer) deleteRetentionBatch(ctx context.Context, observe retentionKeyObserver, keys []intakeDeleteKey,
	outcomes []retirementDeleteOutcome,
) (removed int, changed bool, err error) {
	strict := r.compact != nil || r.managedExpiry != nil
	objects := make([]types.ObjectIdentifier, 0, len(keys))
	dispatched := make(map[string]int, len(keys))
	lookup := observe.page(ctx, keys)
	for i, ref := range keys {
		object, err := lookup(ref.Key)
		if errors.Is(err, fs.ErrNotExist) {
			if outcomes != nil {
				outcomes[i] = retirementAlreadyAbsent
			}
			continue
		}
		if err != nil {
			return 0, changed, err
		}
		if aws.ToString(object.ETag) != ref.ETag || aws.ToInt64(object.Size) != int64(ref.Bytes) {
			cause := fmt.Errorf("marked S3 object %q changed", ref.Key)
			if outcomes == nil {
				return 0, true, cause
			}
			outcomes[i], changed = retirementPreconditionFailed, true
			continue
		}
		dispatched[ref.Key] = i
		objects = append(objects, types.ObjectIdentifier{Key: aws.String(ref.Key), ETag: aws.String(ref.ETag)})
	}
	var deleteErr error
	if len(objects) != 0 {
		var out *s3.DeleteObjectsOutput
		out, deleteErr = r.deleteRetentionObjects(ctx, observe, objects)
		if strict && intakePrecondition(deleteErr) {
			changed = true
		}
		if out != nil {
			for _, success := range out.Deleted {
				if i, ok := dispatched[aws.ToString(success.Key)]; ok && outcomes != nil {
					outcomes[i] = retirementDeleted
				}
			}
			for _, failure := range out.Errors {
				key, code := aws.ToString(failure.Key), aws.ToString(failure.Code)
				if deleteErr == nil {
					deleteErr = fmt.Errorf("S3 rejected deletion of %q: %s", key, code)
				}
				i, ok := dispatched[key]
				if !ok {
					continue
				}
				if outcomes != nil {
					outcomes[i] = retirementDeleteError
				}
				switch code {
				case "NoSuchKey", "NotFound", "404":
					if outcomes != nil {
						outcomes[i] = retirementAlreadyAbsent
					}
				case "PreconditionFailed", "ConditionalRequestConflict", "409", "412":
					changed = changed || strict
					if outcomes != nil {
						outcomes[i] = retirementPreconditionFailed
					}
				}
			}
		}
		lookup = observe.page(ctx, keys)
	}
	for i, ref := range keys {
		object, err := lookup(ref.Key)
		switch {
		case outcomes != nil && outcomes[i] == retirementPreconditionFailed:
			deleteErr = errors.Join(deleteErr, fmt.Errorf("marked S3 object %q changed", ref.Key))
		case errors.Is(err, fs.ErrNotExist):
			if i == removed {
				removed++
			}
		case err != nil:
			return removed, changed, errors.Join(deleteErr, err)
		case aws.ToString(object.ETag) != ref.ETag || aws.ToInt64(object.Size) != int64(ref.Bytes):
			changed = true
			if outcomes != nil {
				outcomes[i] = retirementPreconditionFailed
			}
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

func (r *IntakeReclaimer) deleteRetentionObjects(ctx context.Context, observe retentionKeyObserver,
	objects []types.ObjectIdentifier,
) (*s3.DeleteObjectsOutput, error) {
	call, cancel, err := r.retentionDeleteContext(ctx, observe.timeout)
	if err != nil {
		return nil, err
	}
	var options []func(*s3.Options)
	if r.compact != nil {
		options = append(options, func(o *s3.Options) { o.Retryer = aws.NopRetryer{} })
	}
	out, err := observe.client.DeleteObjects(call, &s3.DeleteObjectsInput{
		Bucket: &observe.bucket, Delete: &types.Delete{Objects: objects},
	}, options...)
	cancel()
	if r.compact == nil && r.managedExpiry == nil || !conditionalBulkUnavailable(err) {
		return out, err
	}
	results := make([]error, len(objects))
	var group errgroup.Group
	group.SetLimit(maxS3Uploads)
	for i, object := range objects {
		group.Go(func() error {
			call, cancel, err := r.retentionDeleteContext(ctx, observe.timeout)
			if err == nil {
				_, err = observe.client.DeleteObject(call, &s3.DeleteObjectInput{
					Bucket: &observe.bucket, Key: object.Key, IfMatch: object.ETag,
				})
				cancel()
			}
			results[i] = err
			return nil
		})
	}
	_ = group.Wait()
	out = &s3.DeleteObjectsOutput{}
	for i, err := range results {
		object := objects[i]
		switch {
		case err == nil:
			out.Deleted = append(out.Deleted, types.DeletedObject{Key: object.Key})
		case intakePrecondition(err) || compactPreconditionFailed(err):
			out.Errors = append(out.Errors, types.Error{Key: object.Key, Code: aws.String("PreconditionFailed")})
		default:
			out.Errors = append(out.Errors, types.Error{Key: object.Key, Code: aws.String(err.Error())})
		}
	}
	return out, nil
}

func (r *IntakeReclaimer) retentionDeleteContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc, error) {
	if r.lease.elapsed()+timeout >= intakeLeaseSafe {
		return nil, nil, ErrIntakeFenced
	}
	if err := checkCatalogFence(ctx, timeout); err != nil {
		return nil, nil, err
	}
	call, cancel := context.WithTimeout(ctx, timeout)
	return call, cancel, nil
}

func conditionalBulkUnavailable(err error) bool {
	var response *smithyhttp.ResponseError
	if errors.As(err, &response) {
		switch response.HTTPStatusCode() {
		case http.StatusNotImplemented, http.StatusMethodNotAllowed:
			return true
		}
	}
	var api smithy.APIError
	return errors.As(err, &api) && (api.ErrorCode() == "NotImplemented" || api.ErrorCode() == "UnsupportedOperation")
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
