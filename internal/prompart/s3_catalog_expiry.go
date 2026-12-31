package prompart

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const (
	catalogExpiryBatch      = 256
	catalogExpirySweepKeys  = 1024
	catalogExpiryPlanKeys   = 4096
	catalogExpiryPlanLimit  = 2 << 20
	catalogExpiryStockKeys  = 65536
	catalogExpiryStockBytes = 1 << 30
)

type catalogExpiryIdentity struct {
	First, Last uint64
	Manifest    string
	Recovery    string
	MaxMS       int64
	OrphanRoot  string `json:",omitempty"`
	Replacement string `json:",omitempty"`
	Mirror      bool   `json:",omitempty"`
}

// CatalogExpiryGeneration is an exact whole-generation candidate. Bytes
// includes the query closure and any canonical objects in the same shard.
type CatalogExpiryGeneration struct {
	catalogExpiryIdentity
	Bytes uint64
	keys  []intakeDeleteKey
}

type CatalogExpiryPlan struct {
	RetainedBeforeMS int64
	Generations      []CatalogExpiryGeneration

	current  committedCatalog
	frontier IntakeCheckpointFrontier

	compactReceipt, compactMirror catalogStateReceipt
	compactDestination            committedCatalog
	mirrorGenerations             []CatalogExpiryGeneration
}

// EnableCatalogExpiry opens a bounded, separate plan namespace. Expiry
// needs DeleteObject access but does not enable journal or loose-seal GC.
func (p *S3BlockPublisher) EnableCatalogExpiry(ctx context.Context, prefix string, l *IntakeJournalLease) (*IntakeReclaimer, error) {
	return p.enableCatalogExpiry(ctx, prefix, l, nil)
}

func (p *S3BlockPublisher) enableCatalogExpiry(ctx context.Context, prefix string, l *IntakeJournalLease, managed *compactProofReclaimer) (*IntakeReclaimer, error) {
	if !validBlockUploadsPrefix(prefix) || l == nil || l.checkpoint == nil {
		return nil, errors.New("catalog expiry requires a managed catalog and owner lease")
	}
	r := &IntakeReclaimer{
		lease: l, owner: l.CheckpointFrontier().Owner, binding: l.checkpoint.binding,
		expiryCatalog: prefix, managedExpiry: managed, timeout: max(p.source.timeout, l.journal.timeout),
		stock: intakeStock{
			budget: IntakeStockBudget{
				Bytes: catalogExpiryStockBytes, Keys: catalogExpiryStockKeys,
				// Leave room to replace an abandoned mark before its
				// predecessor can relinquish its reservation.
				ReclamationBytes: 2 * catalogExpiryPlanLimit, ReclamationKeys: 6,
			},
			keys: make(map[string]uint64),
		},
	}
	r.planPrefix = fmt.Sprintf("%sretention-v1/%x/expiry/%s/", l.journal.base, r.owner, prefix)
	r.guard = p.catalogExpiryGuard(prefix, l)
	if managed != nil {
		r.binding = managed.binding
		r.planPrefix = fmt.Sprintf("%sretention-v1/%x/compact-expiry/%s/", l.journal.base, r.owner, prefix)
		r.timeout = max(r.timeout, managed.destination.timeout)
		r.guard = managed.guard(l)
	}
	if err := r.verifyBucket(ctx); err != nil {
		return nil, err
	}
	if err := r.loadStockPrefix(ctx, r.planPrefix); err != nil {
		return nil, fmt.Errorf("load catalog expiry plans: %w", err)
	}
	return r, nil
}

// PlanCatalogExpiry uses S3 time and verifies the closure without changing
// any owner, catalog, or hold. A bounded pass can be repeated after commit.
func (p *S3BlockPublisher) PlanCatalogExpiry(ctx context.Context, prefix string, l *IntakeJournalLease, window time.Duration) (CatalogExpiryPlan, error) {
	if window <= 0 {
		return CatalogExpiryPlan{}, nil
	}
	s := p.catalogReadback()
	current, err := s.committedCatalog(ctx, prefix, p.prefix)
	if err != nil {
		return CatalogExpiryPlan{}, err
	}
	receipt, err := s.readCatalogState(ctx, prefix)
	if err != nil {
		return CatalogExpiryPlan{}, err
	}
	if receipt.now.IsZero() {
		return CatalogExpiryPlan{}, ErrS3CatalogCoverage
	}
	f := l.CheckpointFrontier()
	name := hex.EncodeToString(f.Owner[:])
	i, ok := current.root.owner(name)
	if !ok {
		return CatalogExpiryPlan{}, ErrS3CatalogCoverage
	}
	plan := CatalogExpiryPlan{
		RetainedBeforeMS: max(f.RetainedBeforeMS, receipt.now.Add(-window).UnixMilli()),
		current:          current, frontier: f,
	}
	o := current.root.Owners[i]
	if o.RetainedBeforeMS > f.RetainedBeforeMS {
		return CatalogExpiryPlan{}, ErrS3CatalogCoverage
	}
	probe := IntakeReclaimer{lease: l}
	for _, g := range o.Generations {
		if !g.expiresBefore(plan.RetainedBeforeMS) {
			continue
		}
		// If there is a seal recovery inventory, keep the last closure
		// boundary and every generation outside the closed loose prefix.
		if g.Recovery != "" && (f.Base.FirstLoose == 0 || g.Last >= f.Base.FirstLoose-1) {
			continue
		}
		if len(plan.Generations) == catalogExpiryBatch {
			break
		}
		item, err := s.captureExpiryGeneration(ctx, prefix, name, g, &probe)
		if err != nil {
			return CatalogExpiryPlan{}, err
		}
		if item.MaxMS >= plan.RetainedBeforeMS {
			continue // A nominal label-query block can outlive its samples.
		}
		plan.Generations = append(plan.Generations, item)
	}
	return plan, nil
}

func (s *s3ReadSource) captureExpiryGeneration(ctx context.Context, prefix, owner string, g catalogGeneration,
	probe *IntakeReclaimer,
) (CatalogExpiryGeneration, error) {
	keys := make(map[string]struct{})
	shard := catalogShard(prefix, owner, g)
	pin, _ := catalogDigest(g.Manifest)
	blocks, err := s.openCatalogGeneration(ctx, prefix, owner, g)
	if err != nil {
		return CatalogExpiryGeneration{}, err
	}
	maxMS := compactExpiryMaxMS(blocks)
	if err := errors.Join(holdCatalogPublication(keys, shard, pin, blocks), closeCatalogBlocks(blocks)); err != nil {
		return CatalogExpiryGeneration{}, err
	}
	if probe.managedExpiry != nil {
		if len(blocks) == 0 {
			return CatalogExpiryGeneration{}, ErrS3CatalogCoverage
		}
		if err := s.holdCompactRecoveryObjects(ctx, shard, owner, g, keys); err != nil {
			return CatalogExpiryGeneration{}, err
		}
	}
	if g.Recovery != "" {
		if err := s.holdExpiryRecovery(ctx, prefix, owner, g, keys); err != nil {
			return CatalogExpiryGeneration{}, err
		}
	}
	if len(keys) > catalogExpiryPlanKeys {
		return CatalogExpiryGeneration{}, fmt.Errorf("catalog generation %s exceeds expiry plan key limit", g.Manifest)
	}
	item := CatalogExpiryGeneration{
		catalogExpiryIdentity: catalogExpiryIdentity{First: g.First, Last: g.Last, Manifest: g.Manifest, Recovery: g.Recovery, MaxMS: maxMS},
		keys:                  make([]intakeDeleteKey, 0, len(keys)),
	}
	for key := range keys {
		var ref intakeDeleteKey
		if probe.managedExpiry != nil {
			var err error
			ref, err = s.captureCompactExpiryKey(ctx, key)
			if err != nil {
				return CatalogExpiryGeneration{}, err
			}
		} else if err := captureRetentionKey(ctx, s.client, s.bucket, s.timeout, key, func(key intakeDeleteKey) error {
			ref = key
			return nil
		}); err != nil {
			return CatalogExpiryGeneration{}, err
		}
		if ref.Bytes > math.MaxUint64-item.Bytes {
			return CatalogExpiryGeneration{}, ErrS3Corrupt
		}
		item.Bytes += ref.Bytes
		item.keys = append(item.keys, ref)
	}
	return item, nil
}

func compactExpiryMaxMS(blocks []sealedBlock) int64 {
	maxMS := int64(math.MinInt64)
	for _, block := range blocks {
		maxMS = max(maxMS, block.manifest.SourceBounds.MaxTime-1, block.parts[0].desc.MaxMS)
	}
	return maxMS
}

func (s *s3ReadSource) captureCompactExpiryKey(ctx context.Context, key string) (intakeDeleteKey, error) {
	pin, ok := catalogDigest(key[strings.LastIndexByte(key, '/')+1:])
	if !ok {
		return intakeDeleteKey{}, ErrS3Corrupt
	}
	object, checksum, err := s.headCompactRetirementObject(ctx, key, true)
	if err != nil {
		return intakeDeleteKey{}, err
	}
	if err := s.verifyCompactRetirementObject(ctx, object, checksum, blob{SHA256: pin, Bytes: object.Bytes}); err != nil {
		return intakeDeleteKey{}, err
	}
	return intakeDeleteKey{Key: object.Key, ETag: object.ETag, Bytes: object.Bytes, SHA256: &pin}, nil
}

func (s *s3ReadSource) holdExpiryRecovery(ctx context.Context, prefix, owner string, g catalogGeneration, keys map[string]struct{}) error {
	inventory, err := s.readCatalogSealInventory(ctx, prefix, owner, g)
	if err != nil {
		return err
	}
	if inventory.Query != g.Manifest {
		return ErrS3CatalogCoverage
	}
	id, err := hex.DecodeString(owner)
	if err != nil || len(id) != len(v2part.PartID{}) {
		return ErrS3Corrupt
	}
	shard := catalogShard(prefix, owner, g)
	pin, _ := catalogDigest(inventory.Canonical)
	raw, err := s.readPinned(ctx, pin, s3ObjectKey(shard, "manifest", pin), pin, maxInventoryBytes)
	if err != nil {
		return err
	}
	m, err := parseFloatSealManifest(raw, v2part.PartID(id), g.First, g.Last, floatIntakeStream)
	if err != nil {
		return err
	}
	query, err := catalogSealManifest(m)
	if err != nil {
		return err
	}
	queryPin, _ := catalogDigest(g.Manifest)
	if queryPin != sha256.Sum256(query) {
		return ErrS3Corrupt
	}
	keys[catalogSealInventoryKey(prefix, owner, g.Recovery)] = struct{}{}
	keys[s3ObjectKey(shard, "manifest", pin)] = struct{}{}
	for _, part := range m.Parts {
		for _, ref := range []struct {
			kind string
			blob blob
		}{{"membership", m.Membership[part]}, {"late", m.LateObjects[part]}} {
			if ref.blob != (blob{}) {
				keys[s3ObjectKey(shard, ref.kind, ref.blob.SHA256)] = struct{}{}
			}
		}
	}
	return nil
}

// CommitCatalogExpiry first writes immutable drafts, then commits the
// owner extent, then swaps the reader pointer. After either CAS a retry
// recomputes from the persisted owner and current catalog.
func (p *S3BlockPublisher) CommitCatalogExpiry(ctx context.Context, r *IntakeReclaimer, plan CatalogExpiryPlan) error {
	r.sweepMu.Lock()
	defer r.sweepMu.Unlock()
	f, current := plan.frontier, plan.current
	if !f.Base.Catalog.valid(f.Base.Through) || plan.RetainedBeforeMS <= 0 {
		return nil
	}
	if err := r.verifyBucket(ctx); err != nil {
		return err
	}
	s, prefix := p.catalogReadback(), r.expiryCatalog
	name := hex.EncodeToString(f.Owner[:])
	i, found := current.root.owner(name)
	if !found {
		return ErrS3CatalogCoverage
	}
	if err := s.verifyCatalogAnchor(ctx, prefix, current, f.Owner, f.Base.Catalog); err != nil {
		return err
	}
	if len(plan.Generations) == 0 {
		if plan.RetainedBeforeMS == f.RetainedBeforeMS {
			return nil
		}
		// Record policy progress without rewriting the immutable catalog
		// solely to advance a clock. The query floor changes on omission.
		return r.lease.commitCatalogExpiry(ctx, f, plan.RetainedBeforeMS, false)
	}
	for i, item := range plan.Generations {
		draft := intakeDeletePlan{
			Version: 2, Scope: r.binding, Owner: r.owner, Expiry: &item.catalogExpiryIdentity,
			Grace: intakeRetentionMinimumGrace + r.timeout, Keys: item.keys,
		}
		if err := r.writePlan(ctx, f.Base, draft); err != nil {
			// Publish the staged prefix so a full registry can release
			// credit when those plans finish. Unstaged entries stay live.
			if i != 0 && errors.Is(err, ErrIntakeStockCredit) {
				plan.Generations = plan.Generations[:i]
				break
			}
			return err
		}
	}
	next := current.root
	next.Owners = slices.Clone(next.Owners)
	o := &next.Owners[i]
	o.RetainedBeforeMS = plan.RetainedBeforeMS
	generations := slices.Clone(o.Generations)
	o.Generations = slices.DeleteFunc(generations, func(g catalogGeneration) bool {
		k, ok := slices.BinarySearchFunc(plan.Generations, g.Last, func(e CatalogExpiryGeneration, last uint64) int {
			if e.Last < last {
				return -1
			}
			if e.Last > last {
				return 1
			}
			return 0
		})
		return ok && plan.Generations[k].Manifest == g.Manifest && g.expiresBefore(o.RetainedBeforeMS)
	})
	if !next.follows(current.root) {
		return ErrS3CatalogCoverage
	}
	receipt, err := s.readCatalogState(ctx, prefix)
	if err != nil {
		return err
	}
	if receipt.etag == "" {
		return ErrS3CatalogCoverage
	}
	if err := s.verifyCatalogFloor(ctx, prefix, receipt.state, current.root); err != nil {
		return err
	}
	return s.withCatalogFence(ctx, prefix, p.prefix, receipt, func(call context.Context, fence *catalogFence) error {
		if err := s.catalogStillCurrent(call, prefix, current); err != nil {
			return err
		}
		if err := r.lease.commitCatalogExpiry(call, f, plan.RetainedBeforeMS, false); err != nil {
			return err
		}
		if fence.state.Floor.Root == "" {
			if err := fence.advanceFloor(call, current.pointer); err != nil {
				return err
			}
		}
		if err := p.verifyCatalogRetiredMarker(call, prefix); err != nil {
			return err
		}
		pointer, err := p.publishCatalogRoot(call, prefix, current.etag, next, r.lease.CatalogCommitContext)
		if err != nil {
			return err
		}
		return fence.advanceFloor(call, pointer)
	})
}

func (r *IntakeReclaimer) validExpiryPlan(p intakeDeletePlan) bool {
	g := p.Expiry
	if r.expiryCatalog == "" || g == nil || p.Version != 2 || p.Scope != r.binding || p.Owner != r.owner ||
		p.Grace < intakeRetentionMinimumGrace || len(p.Keys) == 0 || len(p.Keys) > catalogExpiryPlanKeys ||
		p.Supersedes != "" && !validRetentionDigest(p.Supersedes) {
		return false
	}
	if g.Replacement != "" && (r.managedExpiry == nil || g.Mirror || g.Recovery != "" ||
		g.OrphanRoot != "" || g.MaxMS != 0 || p.Supersedes != "" ||
		g.Replacement == g.Manifest || !validRetentionDigest(g.Replacement)) {
		return false
	}
	prefix := r.expiryCatalog
	if g.Mirror {
		if r.managedExpiry == nil || r.managedExpiry.destination == nil {
			return false
		}
		prefix = r.managedExpiry.copyPrefix
	}
	if g.OrphanRoot != "" {
		return validRetentionDigest(g.OrphanRoot) && len(p.Keys) == 1 &&
			p.Keys[0].Key == catalogRoot+prefix+"/root/"+g.OrphanRoot &&
			(r.managedExpiry == nil || p.Keys[0].SHA256 != nil && *p.Keys[0].SHA256 == mustCatalogPin(g.OrphanRoot)) &&
			p.Keys[0].ETag != "" && len(p.Keys[0].ETag) <= 256 && p.Keys[0].Bytes != 0
	}
	if g.First == 0 || g.Last < g.First || !validRetentionDigest(g.Manifest) ||
		g.Recovery != "" && !validRetentionDigest(g.Recovery) {
		return false
	}
	owner := hex.EncodeToString(r.owner[:])
	shard := catalogShard(prefix, owner, catalogGeneration{Manifest: g.Manifest})
	objectPrefix := "prom-pub-v1/" + hex.EncodeToString([]byte(shard)) + "/"
	recoveryKey := catalogSealInventoryKey(prefix, owner, g.Recovery)
	priorKey := ""
	for i, ref := range p.Keys {
		if (r.managedExpiry == nil || i > 1) && ref.Key <= priorKey || ref.ETag == "" || len(ref.ETag) > 256 || ref.Bytes == 0 || ref.First != 0 || ref.Last != 0 {
			return false
		}
		priorKey = ref.Key
		if g.Recovery != "" && ref.Key == recoveryKey {
			continue
		}
		suffix, ok := strings.CutPrefix(ref.Key, objectPrefix)
		kind, pin, split := strings.Cut(suffix, "/")
		if !ok || !split || !validRetentionDigest(pin) ||
			r.managedExpiry != nil && (ref.SHA256 == nil || *ref.SHA256 != mustCatalogPin(pin)) {
			return false
		}
		if r.managedExpiry != nil && (i == 0) != (kind == "manifest" && pin == g.Manifest) {
			return false
		}
		switch kind {
		case "manifest", "descriptor", "data", "index", "frames":
		case "membership", "late":
			if g.Recovery == "" && r.managedExpiry == nil {
				return false
			}
		default:
			return false
		}
	}
	return true
}
