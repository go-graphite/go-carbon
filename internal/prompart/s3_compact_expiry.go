package prompart

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// The registry authorizes exactly these immutable plans. A crash before
// this receipt leaves drafts. A crash after it retries the same successor
// and object identities, including the independent destination's ETags.
type compactExpiryBatch struct {
	Before, After string
	CutoffMS      int64
	Plans         []string
	Next, Cleaned int
}

func (b compactExpiryBatch) valid() bool {
	if !validRetentionDigest(b.Before) || !validRetentionDigest(b.After) || b.Before == b.After || b.CutoffMS <= 0 ||
		len(b.Plans) == 0 || len(b.Plans)%2 != 0 || len(b.Plans) > 2*catalogExpiryBatch ||
		b.Next < 0 || b.Next > len(b.Plans) || b.Cleaned < 0 || b.Cleaned > b.Next || b.Next-b.Cleaned > 1 {
		return false
	}
	seen := make(map[string]bool, len(b.Plans))
	for _, id := range b.Plans {
		if !validRetentionDigest(id) || seen[id] {
			return false
		}
		seen[id] = true
	}
	return true
}

// EnableCompactCatalogExpiry is available only through the managed compact
// reclaimer. The independent replica is required for destructive expiry.
func (r *IntakeReclaimer) EnableCompactCatalogExpiry(ctx context.Context) (*IntakeReclaimer, error) {
	m := r.compact
	if m == nil || m.destination == nil {
		return nil, ErrS3CatalogCoverage
	}
	return m.publisher.enableCatalogExpiry(ctx, m.prefix, r.lease, m)
}

// HoldsCompactExpiryBase keeps the live checkpoint suffix distinct while
// the expiry receipt still depends on the same-boundary replacement.
func (r *IntakeReclaimer) HoldsCompactExpiryBase(ctx context.Context, base IntakeCheckpointBase) (bool, error) {
	m := r.managedExpiry
	receipt, err := m.publisher.source.readCatalogState(ctx, m.prefix)
	if err != nil {
		return false, err
	}
	proof := receipt.state.Compact
	if proof == nil || proof.ReadOnly || proof.Binding != r.binding || proof.Base != base {
		return false, ErrS3CatalogCoverage
	}
	return proof.Expiry != nil, nil
}

func (r *IntakeReclaimer) PlanCompactCatalogExpiry(ctx context.Context, window time.Duration) (CatalogExpiryPlan, error) {
	if r.managedExpiry == nil || window <= 0 {
		return CatalogExpiryPlan{}, nil
	}
	m := r.managedExpiry
	s := m.publisher.catalogReadback()
	current, err := s.committedCatalogMode(ctx, m.prefix, m.publisher.prefix, true)
	if err != nil {
		return CatalogExpiryPlan{}, err
	}
	receipt, err := s.readCatalogState(ctx, m.prefix)
	if err != nil {
		return CatalogExpiryPlan{}, err
	}
	f := r.lease.CheckpointFrontier()
	proof := receipt.state.Compact
	if proof == nil || proof.ReadOnly || proof.Binding != m.binding || proof.Base != f.Base || receipt.now.IsZero() {
		return CatalogExpiryPlan{}, ErrS3CatalogCoverage
	}
	if proof.Expiry != nil || proof.Pending != "" || len(proof.Committed) != 0 ||
		!f.Base.Compact || current.anchor(m.prefix, f.Owner) != f.Base.Catalog || proof.LooseComplete == 0 ||
		hasPendingCompactPublication(receipt.state) {
		return CatalogExpiryPlan{}, nil
	}
	if err := s.verifyManagedCompactRoot(ctx, m.prefix, receipt.state, current.root, true); err != nil {
		return CatalogExpiryPlan{}, err
	}
	destination, mirror, err := m.verifyDestination(ctx, m.publisher.prefix, r.owner, floatVerifyBodies)
	if err != nil {
		return CatalogExpiryPlan{}, err
	}
	if proof.Mirror == nil || !proof.Mirror.matches(destination, mirror) || destination.pointer.Root != current.pointer.Root {
		return CatalogExpiryPlan{}, nil
	}
	plan := CatalogExpiryPlan{
		RetainedBeforeMS: max(f.RetainedBeforeMS, receipt.now.Add(-window).UnixMilli()),
		current:          current, frontier: f, compactReceipt: receipt, compactMirror: mirror, compactDestination: destination,
	}
	o := current.root.Owners[0]
	if o.RetainedBeforeMS > f.RetainedBeforeMS {
		return CatalogExpiryPlan{}, ErrS3CatalogCoverage
	}
	for _, g := range o.Generations {
		if len(plan.Generations) == catalogExpiryBatch || g.Last > proof.LooseComplete {
			break
		}
		if len(g.Tenants) == 0 || !g.expiresBefore(plan.RetainedBeforeMS) {
			continue
		}
		local, err := r.captureProvedExpiryGeneration(ctx, m.primaryClosure.latest.Load(), current, receipt, g, false)
		if err != nil {
			return CatalogExpiryPlan{}, err
		}
		if local.MaxMS >= plan.RetainedBeforeMS {
			continue
		}
		remote, err := r.captureProvedExpiryGeneration(ctx, m.mirrorClosure.latest.Load(), destination, mirror, g, true)
		if err != nil || local.catalogExpiryIdentity != remote.catalogExpiryIdentity {
			return CatalogExpiryPlan{}, errors.Join(ErrS3CatalogCoverage, err)
		}
		remote.Mirror = true
		plan.Generations = append(plan.Generations, local)
		plan.mirrorGenerations = append(plan.mirrorGenerations, remote)
	}
	return plan, nil
}

func hasPendingCompactPublication(state managedCatalogState) bool {
	for _, hold := range state.Holds {
		if hold.Kind == catalogHoldPendingPublish {
			return true
		}
	}
	return false
}

// CommitCompactCatalogExpiry installs the omission intent before the
// policy and pointer CAS. An existing intent has priority over discovery.
func (r *IntakeReclaimer) CommitCompactCatalogExpiry(ctx context.Context, plan CatalogExpiryPlan, reader *Reader) (err error) {
	r.sweepMu.Lock()
	defer r.sweepMu.Unlock()
	m := r.managedExpiry
	if m == nil {
		return ErrS3CatalogCoverage
	}
	s := m.publisher.catalogReadback()
	receipt, err := s.readCatalogState(ctx, m.prefix)
	if err != nil {
		return err
	}
	if proof := receipt.state.Compact; proof == nil || proof.Binding != m.binding {
		return ErrS3CatalogCoverage
	}
	batchInProgress := receipt.state.Compact.Expiry
	if batchInProgress == nil && len(plan.Generations) == 0 {
		return nil
	}
	// The writable query route waits for the committed inventory before
	// serving another snapshot. Existing queries drain at the inventory swap.
	reader.setCatalogCoverageError(ErrS3CatalogCoverage)
	defer func() { err = errors.Join(err, r.refreshWritableCompactExpiry(ctx, reader)) }()
	if batchInProgress != nil {
		return r.publishCompactExpiry(ctx, *batchInProgress)
	}
	if receipt.etag != plan.compactReceipt.etag || len(plan.Generations) != len(plan.mirrorGenerations) {
		return ErrS3CatalogCoverage
	}
	batch := compactExpiryBatch{Before: plan.current.pointer.Root, CutoffMS: plan.RetainedBeforeMS}
	base := plan.frontier.Base
stage:
	for i, local := range plan.Generations {
		var ids [2]string
		for endpoint, item := range [...]CatalogExpiryGeneration{local, plan.mirrorGenerations[i]} {
			draft := intakeDeletePlan{
				Version: 2, Scope: r.binding, Owner: r.owner, Expiry: &item.catalogExpiryIdentity,
				Grace: max(receipt.state.Compact.Grace, intakeRetentionMinimumGrace+r.timeout), Keys: item.keys,
			}
			r.sortRetirementKeys(draft)
			key, _, err := r.encodePlan(draft)
			if err != nil {
				return err
			}
			if err := r.writePlan(ctx, base, draft); err != nil {
				if i != 0 && errors.Is(err, ErrIntakeStockCredit) {
					plan.Generations = plan.Generations[:i]
					break stage
				}
				return err
			}
			ids[endpoint] = strings.TrimPrefix(key, r.planPrefix)
		}
		batch.Plans = append(batch.Plans, ids[:]...)
	}
	next := plan.current.root
	next.Owners = slices.Clone(next.Owners)
	next.Owners[0].omitCompactGenerations(plan.Generations, plan.RetainedBeforeMS)
	if !next.follows(plan.current.root) {
		return ErrS3CatalogCoverage
	}
	raw, pin, err := catalogRootBytes(next)
	if err != nil {
		return err
	}
	batch.After = hex.EncodeToString(pin[:])
	if err := r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
		p := roots.compact
		proof := p.fence.state.Compact
		if p.receipt.etag != receipt.etag || p.mirror.etag != plan.compactMirror.etag ||
			p.catalog.etag != plan.current.etag || p.destination.etag != plan.compactDestination.etag ||
			proof.Expiry != nil || proof.Pending != "" || len(proof.Committed) != 0 || proof.Base != base {
			return ErrS3CatalogCoverage
		}
		key := catalogRoot + m.prefix + "/root/" + batch.After
		if err := m.publisher.put(call, key, bytes.NewReader(raw), int64(len(raw)), pin); err != nil {
			return err
		}
		if _, err := s.readCatalogRoot(call, m.prefix, batch.After); err != nil {
			return err
		}
		return r.fencedCompactFrontier(call, plan.frontier, func(call context.Context) error {
			return updateCompactExpiry(call, p.fence, &batch)
		})
	}); err != nil {
		return err
	}
	return r.publishCompactExpiry(ctx, batch)
}

func updateCompactExpiry(ctx context.Context, fence *catalogFence, batch *compactExpiryBatch) error {
	state := fence.state
	proof := *state.Compact
	proof.Expiry = batch
	state.Compact = &proof
	return fence.update(ctx, state)
}

func (r *IntakeReclaimer) publishCompactExpiry(ctx context.Context, batch compactExpiryBatch) error {
	m := r.managedExpiry
	s, prefix := m.publisher.catalogReadback(), m.prefix
	f := r.lease.CheckpointFrontier()
	next, err := s.readCatalogRoot(ctx, prefix, batch.After)
	if err != nil {
		return err
	}
	c, err := s.committedCatalogMode(ctx, prefix, m.publisher.prefix, true)
	if err != nil {
		return err
	}
	if c.pointer.Root != batch.Before && c.pointer.Root != batch.After {
		// Once the same-P anchor was installed, appends can make the
		// exact expiry successor historical. Its plans remain pending.
		if c.root.follows(next) && f.Base.Catalog.Root != mustCatalogPin(batch.Before) {
			return nil
		}
		return ErrS3CatalogCoverage
	}
	if !next.follows(c.root) || next.Owners[0].LooseAfter != f.Base.Catalog.Through ||
		next.Owners[0].RetainedBeforeMS != batch.CutoffMS {
		return ErrS3CatalogCoverage
	}
	if c.pointer.Root == batch.Before {
		if err := r.verifyCompactExpirySuccessor(ctx, c.root, batch); err != nil {
			return err
		}
	}
	successor := committedCatalog{root: next, pointer: catalogPointer{Root: batch.After, Floors: next.floors()}}
	if err := m.verifyExpiryClosure(ctx, successor, r.owner); err != nil {
		return err
	}
	return r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
		p := roots.compact
		active := p.fence.state.Compact.Expiry
		if active == nil || active.After != batch.After || p.catalog.etag != c.etag {
			return ErrS3CatalogCoverage
		}
		if c.pointer.Root == batch.After {
			if f.RetainedBeforeMS < batch.CutoffMS {
				return ErrS3CatalogCoverage
			}
			if p.fence.state.Floor.Root != batch.After {
				return p.fence.advanceFloor(call, p.catalog.pointer)
			}
			return nil
		}
		if err := r.lease.commitCatalogExpiry(call, f, batch.CutoffMS, true); err != nil {
			return err
		}
		pointer, err := m.publisher.publishCatalogRoot(call, prefix, c.etag, next, r.lease.CatalogCommitContext)
		if err != nil {
			return err
		}
		return p.fence.advanceFloor(call, pointer)
	})
}

// Reconstruct the exact authorized successor from both immutable plan
// identities before the owner can commit its cutoff.
func (r *IntakeReclaimer) verifyCompactExpirySuccessor(ctx context.Context, before queryCatalog, batch compactExpiryBatch) error {
	if !batch.valid() || len(before.Owners) != 1 {
		return ErrS3CatalogCoverage
	}
	expired := make([]CatalogExpiryGeneration, 0, len(batch.Plans)/2)
	o := before.Owners[0]
	for i := 0; i < len(batch.Plans); i += 2 {
		origin, _, err := r.readPlan(ctx, r.planPrefix+batch.Plans[i], batch.Plans[i])
		if err != nil {
			return err
		}
		destination, _, err := r.readPlan(ctx, r.planPrefix+batch.Plans[i+1], batch.Plans[i+1])
		if err != nil {
			return err
		}
		id, mirror := *origin.Expiry, *destination.Expiry
		if !mirror.Mirror {
			return ErrS3CatalogCoverage
		}
		mirror.Mirror = false
		g, ok := o.generation(id.Last)
		if id != mirror || id.Mirror || id.OrphanRoot != "" || !ok || id.First != g.First || id.Manifest != g.Manifest ||
			id.MaxMS >= batch.CutoffMS || !g.expiresBefore(batch.CutoffMS) ||
			len(expired) != 0 && expired[len(expired)-1].Last >= id.First {
			return ErrS3CatalogCoverage
		}
		expired = append(expired, CatalogExpiryGeneration{catalogExpiryIdentity: id})
	}
	before.Owners = slices.Clone(before.Owners)
	before.Owners[0].omitCompactGenerations(expired, batch.CutoffMS)
	_, pin, err := catalogRootBytes(before)
	if err != nil || pin != mustCatalogPin(batch.After) {
		return errors.Join(ErrS3CatalogCoverage, err)
	}
	return nil
}

func mustCatalogPin(id string) v2part.Digest {
	pin, _ := catalogDigest(id)
	return pin
}

// Copy and expiry both need the recovery sidecars of a compact archive,
// when the manifest references them. A descriptor-only closure is unsafe.
func (s *s3ReadSource) holdCompactRecoveryObjects(ctx context.Context, shard, owner string, g catalogGeneration,
	keys map[string]struct{},
) error {
	pin, _ := catalogDigest(g.Manifest)
	raw, err := s.readPinned(ctx, pin, s3ObjectKey(shard, "manifest", pin), pin, maxInventoryBytes)
	if err != nil {
		return err
	}
	var id v2part.PartID
	_, _ = hex.Decode(id[:], []byte(owner))
	m, err := parseFloatSealManifest(raw, id, g.First, g.Last, floatArchiveStream)
	if err != nil {
		return err
	}
	for _, part := range m.Parts {
		for _, ref := range [...]struct {
			kind string
			blob blob
		}{{"membership", m.Membership[part]}, {"late", m.LateObjects[part]}} {
			if ref.blob != (blob{}) {
				key := s3ObjectKey(shard, ref.kind, ref.blob.SHA256)
				object, checksum, err := s.headCompactRetirementObject(ctx, key, true)
				if err != nil {
					return err
				}
				if err := s.verifyCompactRetirementObject(ctx, object, checksum, ref.blob); err != nil {
					return err
				}
				keys[key] = struct{}{}
			}
		}
	}
	return nil
}

func (r *IntakeReclaimer) refreshWritableCompactExpiry(ctx context.Context, reader *Reader) error {
	m := r.managedExpiry
	s := m.publisher.catalogReadback()
	current, err := s.committedCatalogMode(ctx, m.prefix, m.publisher.prefix, true)
	if err != nil {
		return err
	}
	f := r.lease.CheckpointFrontier()
	if !f.Base.Compact || current.root.Owners[0].RetainedBeforeMS > f.RetainedBeforeMS {
		return ErrS3CatalogCoverage
	}
	if err := s.verifyCatalogAnchor(ctx, m.prefix, current, f.Owner, f.Base.Catalog); err != nil {
		return err
	}
	if err := m.verifyExpiryClosure(ctx, current, f.Owner); err != nil {
		return err
	}
	if err := s.catalogStillCurrent(ctx, m.prefix, current); err != nil {
		return err
	}
	o := current.root.Owners[0]
	if err := reader.expireFloatParts(func(block sealedBlock) bool {
		d := block.parts[0].desc
		return d.Source.Stream == floatArchiveStream && o.omits(d.Source.MinOrder, d.Source.MaxOrder, d.MaxMS)
	}); err != nil {
		return err
	}
	reader.setCatalogCoverageError(nil)
	return nil
}

// Verify the surviving graph. Expiry discovery verifies the selected
// generations, and delete pages check their exact identities.
func (m *compactProofReclaimer) verifyExpiryClosure(ctx context.Context, c committedCatalog, owner v2part.PartID) error {
	s := m.publisher.catalogReadback()
	receipt, err := s.readCatalogState(ctx, m.prefix)
	if err != nil {
		return err
	}
	if proof := receipt.state.Compact; proof == nil || proof.Binding != m.binding {
		return ErrS3CatalogCoverage
	}
	floor, err := s.managedCompactFloor(ctx, m.prefix, receipt.state, c.root, true)
	if err != nil {
		return err
	}
	// A successor can be verified before its pointer CAS. Keep the receipt
	// for the committed catalog until publication succeeds.
	input := compactClosureInputs{previous: m.primaryClosure.latest.Load(), floor: floor}
	_, err = s.verifyCompactClosure(ctx, m.prefix, c, owner, m.binding, false, input, nil, floatVerifyBodies)
	return err
}

// Once an omission is published, a new hold cannot revive that graph.
// Existing named holds are still honored, including retry of a stalled copy.
func (s *s3ReadSource) verifyNewCompactHold(ctx context.Context, prefix, seals string, state managedCatalogState, hold catalogHold) error {
	current, err := s.committedCatalogMode(ctx, prefix, seals, true)
	if err != nil {
		return err
	}
	if err := s.verifyManagedCompactRoot(ctx, prefix, state, current.root, false); err != nil {
		return err
	}
	o := current.root.Owners[0]
	if o.RetainedBeforeMS == 0 {
		return nil
	}
	rootPrefix := catalogRoot + prefix + "/root/"
	generationPrefix := s3PublicationRoot + hex.EncodeToString([]byte(catalogShard(prefix, o.Owner, catalogGeneration{})))
	live := make(map[string]bool, len(o.Generations))
	for _, g := range o.Generations {
		live[g.Manifest] = true
	}
	for _, key := range hold.Keys {
		if id, ok := strings.CutPrefix(key, rootPrefix); ok {
			root, err := s.readCatalogRoot(ctx, prefix, id)
			if err != nil {
				return err
			}
			i, ok := root.owner(o.Owner)
			if !ok || slices.ContainsFunc(root.Owners[i].Generations, func(g catalogGeneration) bool { return !live[g.Manifest] }) {
				return ErrS3CatalogCoverage
			}
		}
		if suffix, ok := strings.CutPrefix(key, generationPrefix); ok {
			id, _, _ := strings.Cut(suffix, "/")
			raw, err := hex.DecodeString(id)
			if err != nil || !live[string(raw)] {
				return ErrS3CatalogCoverage
			}
		}
	}
	return nil
}
