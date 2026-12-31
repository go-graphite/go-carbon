package prompart

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"slices"
	"strings"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"golang.org/x/sync/errgroup"
)

var errCompactExpiryQuarantined = errors.New("compact expiry identity is quarantined")

// SweepCompactOrphanRoots reclaims superseded root documents while
// generation expiry is disabled. A pending generation batch retains its roots.
func (r *IntakeReclaimer) SweepCompactOrphanRoots(ctx context.Context,
	verify func(context.Context, IntakeCheckpointBase) (v2part.Digest, error)) error {
	r.sweepMu.Lock()
	defer r.sweepMu.Unlock()
	if r.managedExpiry == nil {
		return ErrS3CatalogCoverage
	}
	return r.sweepManagedCompactExpiry(ctx, verify, true)
}

func (r *IntakeReclaimer) sweepManagedCompactExpiry(ctx context.Context,
	verify func(context.Context, IntakeCheckpointBase) (v2part.Digest, error), rootsOnly bool,
) (result error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	m := r.managedExpiry
	state, err := m.publisher.source.readCatalogState(ctx, m.prefix)
	if err != nil {
		return err
	}
	proof := state.state.Compact
	if proof == nil || proof.Binding != r.binding || proof.ReadOnly {
		return ErrS3CatalogCoverage
	}
	f := r.lease.CheckpointFrontier()
	batch := proof.Expiry
	if rootsOnly && batch != nil {
		return nil
	}
	children := m.finalMirror && batch == nil
	if f.Base != proof.Base || proof.Pending != "" || len(proof.Committed) != 0 && !children || !f.Base.Compact ||
		batch != nil && (f.Base.Catalog.Root == mustCatalogPin(batch.Before) || f.RetainedBeforeMS < batch.CutoffMS) {
		return nil
	}
	if err := r.verifyBucket(ctx); err != nil {
		return err
	}
	if batch == nil && r.compactExpiryInventoryEmpty(ctx, f, state) {
		return nil
	}
	if !rootsOnly && batch == nil && f.RetainedBeforeMS == 0 && !children {
		return r.discardCompactExpiryDrafts(ctx, f)
	}
	// Check recovery and the retained closure before entering the guarded
	// visitor. Only the empty inventory path can skip the closure check.
	if seal, err := verify(ctx, f.Base); err != nil || seal == (v2part.Digest{}) {
		return errors.Join(ErrS3CatalogCoverage, err)
	}
	if batch == nil {
		return r.sweepCompactExpiryMetadata(ctx, f, rootsOnly || f.RetainedBeforeMS != 0)
	}
	s := m.publisher.catalogReadback()
	current, err := s.committedCatalogMode(ctx, m.prefix, m.publisher.prefix, true)
	if err != nil {
		return err
	}
	// An unrelated expiry batch can wait through its own reader grace.
	// Keep visiting children whose exact replacement is still current.
	for range r.compactChildCandidates(current, current) {
		defer func() { result = errors.Join(result, r.sweepCompactExpiryMetadata(ctx, f, false)) }()
		break
	}
	successor, err := s.readCatalogRoot(ctx, m.prefix, batch.After)
	if err != nil {
		return err
	}
	if !current.root.follows(successor) {
		return ErrS3CatalogCoverage
	}
	visit := func(fn func(context.Context, IntakeRetentionRoots) error) error {
		return r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
			p := roots.compact
			source := p.fence.state.Compact
			if p.catalog.etag != current.etag || source.Expiry == nil || source.Expiry.After != batch.After ||
				source.Expiry.Next != batch.Next || source.Expiry.Cleaned != batch.Cleaned ||
				source.Base != f.Base || source.Pending != "" || len(source.Committed) != 0 ||
				p.fence.state.Floor.Root != p.catalog.pointer.Root ||
				source.Mirror == nil || !source.Mirror.matches(p.destination, p.mirror) ||
				p.mirror.state.Floor.Root != p.destination.pointer.Root ||
				!p.destination.root.follows(successor) {
				return nil
			}
			return fn(call, roots)
		})
	}
	if batch.Cleaned < batch.Next {
		id := batch.Plans[batch.Cleaned]
		key := r.planPrefix + id
		_, etag, err := r.readPlan(ctx, key, id)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		return visit(func(call context.Context, roots IntakeRetentionRoots) error {
			if etag != "" {
				if err := r.finishPlan(call, f.Base, key, etag, roots.Held); err != nil {
					return err
				}
			} else if err := r.removeCompactExpiryMetadata(call, f.Base, key, roots.Held); err != nil {
				return err
			}
			for _, candidate := range [...]string{key, key + "/mark", key + "/cursor"} {
				if _, err := r.head(call, candidate); !errors.Is(err, fs.ErrNotExist) {
					return err // Held evidence still occupies the original receipt.
				}
			}
			return r.advanceCompactExpiry(call, f, roots, func(b *compactExpiryBatch) { b.Cleaned++ })
		})
	}
	if batch.Next == len(batch.Plans) {
		return visit(func(call context.Context, roots IntakeRetentionRoots) error {
			return r.fencedCompactFrontier(call, f, func(call context.Context) error {
				return updateCompactExpiry(call, roots.compact.fence, nil)
			})
		})
	}
	id := batch.Plans[batch.Next]
	key := r.planPrefix + id
	plan, _, err := r.readPlan(ctx, key, id)
	if err != nil {
		return err
	}
	identity := *plan.Expiry
	if identity.OrphanRoot != "" || identity.Replacement != "" || identity.Last > proof.LooseComplete ||
		!successor.Owners[0].omits(identity.First, identity.Last, identity.MaxMS) {
		return ErrS3CatalogCoverage
	}
	return visit(func(call context.Context, roots IntakeRetentionRoots) error {
		held, err := r.compactExpiryHeld(call, roots, identity)
		if err != nil || held {
			return err
		}
		done, err := r.sweepCompactExpiryPlan(call, f, roots, batch.After, key, plan)
		if errors.Is(err, errCompactExpiryQuarantined) {
			// Preserve the quarantined plan and its cursor. Keep its peer
			// if it has not started, then visit the next generation.
			return r.advanceCompactExpiry(call, f, roots, func(b *compactExpiryBatch) {
				b.Next = (b.Next/2 + 1) * 2
				b.Cleaned = b.Next
			})
		}
		if err != nil || !done {
			return err
		}
		return r.advanceCompactExpiry(call, f, roots, func(b *compactExpiryBatch) { b.Next++ })
	})
}

func (r *IntakeReclaimer) advanceCompactExpiry(ctx context.Context, f IntakeCheckpointFrontier, roots IntakeRetentionRoots,
	advance func(*compactExpiryBatch),
) error {
	return r.fencedCompactFrontier(ctx, f, func(call context.Context) error {
		batch := *roots.compact.fence.state.Compact.Expiry
		advance(&batch)
		return updateCompactExpiry(call, roots.compact.fence, &batch)
	})
}

func (r *IntakeReclaimer) compactExpiryHeld(ctx context.Context, roots IntakeRetentionRoots, id catalogExpiryIdentity) (bool, error) {
	m := r.managedExpiry
	p := roots.compact
	owner := hex.EncodeToString(r.owner[:])
	// Either endpoint's old read view or outstanding copy can retain this
	// generation. Pending and previous recovery images were checked first.
	for _, endpoint := range [...]struct {
		source *s3ReadSource
		prefix string
		state  catalogStateReceipt
	}{
		{p.fence.source, m.prefix, p.receipt},
		{m.destination, m.copyPrefix, p.mirror},
	} {
		rootPrefix := catalogRoot + endpoint.prefix + "/root/"
		shard := catalogShard(endpoint.prefix, owner, catalogGeneration{Manifest: id.Manifest})
		shardPrefix := s3PublicationRoot + hex.EncodeToString([]byte(shard)) + "/"
		external := make(map[string]struct{})
		for _, hold := range endpoint.state.state.Holds {
			if !hold.Until.IsZero() && !endpoint.state.now.Before(hold.Until) {
				continue
			}
			if id.Replacement != "" && hold.Replacement != nil &&
				slices.ContainsFunc(hold.Replacement.Children, func(g catalogGeneration) bool { return g.Manifest == id.Manifest }) {
				return true, nil
			}
			for _, key := range hold.Keys {
				if id.OrphanRoot != "" {
					if key == rootPrefix+id.OrphanRoot {
						return true, nil
					}
					continue
				}
				if strings.HasPrefix(key, shardPrefix) || strings.HasPrefix(key, "prom-intake-checkpoint-") ||
					strings.HasPrefix(key, "prom-journal-v1/") && strings.HasSuffix(key, "/owner") {
					return true, nil
				}
				if root, ok := strings.CutPrefix(key, rootPrefix); ok && hold.Kind != catalogHoldReader {
					external[root] = struct{}{}
				}
			}
		}
		if len(external) > catalogExpiryExternalRoots {
			return false, ErrS3CatalogCoverage
		}
		pins := make(map[string]struct{})
		for root := range external {
			if err := endpoint.source.addExpiryRoot(ctx, endpoint.prefix, owner, root, pins); err != nil {
				return false, err
			}
		}
		if _, ok := pins[id.Manifest]; ok {
			return true, nil
		}
	}
	return false, nil
}

func (r *IntakeReclaimer) sweepCompactExpiryPlan(ctx context.Context, f IntakeCheckpointFrontier, roots IntakeRetentionRoots,
	identity, key string, plan intakeDeletePlan,
) (bool, error) {
	mark, cursor, etag, err := r.readProgress(ctx, key, plan)
	if err != nil {
		return false, err
	}
	if !plan.Expiry.Mirror {
		for _, ref := range plan.Keys[:cursor.Next] {
			r.lease.reclaim.stock.release(ref.Key)
		}
	}
	if cursor.Abandoned {
		return false, errCompactExpiryQuarantined
	}
	if cursor.Next == len(plan.Keys) {
		return true, nil
	}
	p := roots.compact
	guard := compactDeleteMark{
		Version: 3, Cohort: identity, Scope: r.binding,
		HoldSerial: p.fence.state.Compact.HoldSerial, MirrorHoldSerial: p.mirror.state.Compact.HoldSerial,
		PrimaryETag: p.catalog.etag, MirrorETag: p.destination.etag,
	}
	if mark.Compact != nil && !mark.Compact.valid(r.binding, identity, true) {
		return false, ErrS3Corrupt
	}
	source, prefix := p.fence.source, r.managedExpiry.prefix
	if plan.Expiry.Mirror {
		source, prefix = r.managedExpiry.destination, r.managedExpiry.copyPrefix
	}
	shard := catalogShard(prefix, hex.EncodeToString(r.owner[:]), catalogGeneration{})
	observe := retentionKeyObserver{source.client, source.bucket, source.timeout,
		[]string{s3PublicationRoot + hex.EncodeToString([]byte(shard))}}
	grace := max(plan.Grace, intakeRetentionMinimumGrace+r.timeout)
	if plan.Expiry.Replacement != "" {
		grace = max(grace, p.fence.state.Compact.Grace, p.mirror.state.Compact.Grace)
	}
	// Child plans bind the grace to the exact merged identity. Appends
	// can change both receipts while that merge and the child's absence
	// remain true. The caller rechecks references on every guarded visit.
	remark := mark.At.IsZero() || plan.Expiry.Replacement == "" && *mark.Compact != guard
	if !remark && (p.receipt.now.Before(mark.At.Add(grace)) || p.mirror.now.Before(mark.At.Add(grace))) {
		return false, nil
	}
	if mark.At.IsZero() || !remark && cursor.Next == 0 && cursor.PageEnd == 0 {
		// Check the whole closure before marking or removing its manifest.
		// The per-page pass below still checks each affected identity
		// immediately before the conditional delete.
		group, check := errgroup.WithContext(ctx)
		group.SetLimit(max(1, min(16, cap(source.slots))))
		batch := 1
		if len(plan.Keys) >= retentionListMinKeys && supportsOrderedS3List(source.client, source.bucket) {
			batch = len(plan.Keys)
		}
		for page := range slices.Chunk(plan.Keys, batch) {
			group.Go(func() error { return verifyRetentionPage(check, observe, page, false) })
		}
		if err := group.Wait(); err != nil {
			if errors.Is(err, errCompactProofIdentity) {
				return false, r.fencedCompactFrontier(ctx, f, func(call context.Context) error {
					return r.quarantineCompactProof(call, key, cursor, etag, err)
				})
			}
			return false, err
		}
	}
	if remark {
		return false, r.fencedCompactFrontier(ctx, f, func(call context.Context) error {
			return r.putCompactExpiryMark(call, key, etag, cursor, guard, roots)
		})
	}
	return false, r.fencedCompactFrontier(ctx, f, func(call context.Context) error {
		attempted := cursor.PageEnd != 0
		end := cursor.PageEnd
		if !attempted {
			end = min(cursor.Next+plan.expiryDeleteBatch(), len(plan.Keys))
			// Remove discovery before deleting any children. The plan
			// retains those exact identities across a lost response.
			if cursor.Next == 0 && plan.Expiry.OrphanRoot == "" {
				end = 1
			}
		}
		page := plan.Keys[cursor.Next:end]
		if err := verifyRetentionPage(call, observe, page, attempted); err != nil {
			if errors.Is(err, errCompactProofIdentity) {
				return r.quarantineCompactProof(call, key, cursor, etag, err)
			}
			return err
		}
		if err := verifyCompactBucket(call, source); err != nil {
			return err
		}
		if !attempted {
			cursor.PageEnd = end
			var err error
			etag, err = r.putCursor(call, key+"/cursor", etag, cursor, nil)
			if err != nil {
				return err
			}
		}
		removed, changed, deleteErr := r.deleteRetentionBatch(call, observe, page, nil)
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
		if !plan.Expiry.Mirror {
			for _, ref := range plan.Keys[old:cursor.Next] {
				r.lease.reclaim.stock.release(ref.Key)
			}
		}
		return deleteErr
	})
}

func (r *IntakeReclaimer) putCompactExpiryMark(ctx context.Context, key, cursorETag string, cursor intakeSweepCursor,
	mark compactDeleteMark, roots IntakeRetentionRoots,
) error {
	var observed time.Time
	if _, err := r.putCursor(ctx, key+"/cursor", cursorETag, cursor, &observed); err != nil {
		return err
	}
	p := roots.compact
	receipt := intakeDeleteMark{Plan: strings.TrimPrefix(key, r.planPrefix),
		At: maxS3Time(observed, maxS3Time(p.receipt.now, p.mirror.now)), Compact: &mark}
	if observed.IsZero() {
		return ErrS3CatalogCoverage
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	markKey := key + "/mark"
	_, etag, err := r.read(ctx, markKey, r.markLimit())
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	j := r.lease.journal
	call, cancel := context.WithTimeout(ctx, j.timeout)
	defer cancel()
	if err := checkCatalogFence(call, j.timeout); err != nil {
		return err
	}
	_, err = j.put(call, strings.TrimPrefix(markKey, j.base), etag, raw)
	return err
}

func (r *IntakeReclaimer) removeCompactExpiryMetadata(ctx context.Context, base IntakeCheckpointBase, key string,
	held map[string]struct{},
) error {
	return r.fenced(ctx, base, func(call context.Context) error {
		r.stock.release(key)
		return errors.Join(r.deleteChild(call, key+"/mark", held), r.deleteChild(call, key+"/cursor", held))
	})
}
