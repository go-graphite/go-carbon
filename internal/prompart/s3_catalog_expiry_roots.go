package prompart

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const (
	catalogExpiryExternalRoots = 64
	catalogExpiryReachable     = 262144
	catalogExpiryOrphanBatch   = 32
)

type catalogExpiryRoots struct {
	current    catalogOwner
	ownerBound int64
	heldPins   map[string]struct{}
	dedicated  bool
}

func (r catalogExpiryRoots) covers(g catalogExpiryIdentity) bool {
	if g.OrphanRoot != "" {
		return r.dedicated && r.current.RetainedBeforeMS > 0
	}
	bound := min(r.current.RetainedBeforeMS, r.ownerBound)
	if bound == 0 || r.current.LooseAfter < g.Last || g.MaxMS >= bound {
		return false
	}
	// The range must be a hole, not a replacement or amendment.
	i, _ := slices.BinarySearchFunc(r.current.Generations, g.First, func(live catalogGeneration, first uint64) int {
		if live.Last < first {
			return -1
		}
		return 1
	})
	return i == len(r.current.Generations) || r.current.Generations[i].First > g.Last
}

func (r catalogExpiryRoots) superseded(g catalogExpiryIdentity) bool {
	if g.OrphanRoot != "" {
		return false
	}
	live, found := r.current.generation(g.Last)
	return found && live.First == g.First && live.Revision > 1
}

func (r catalogExpiryRoots) pins(g catalogExpiryIdentity) bool {
	_, query := r.heldPins[g.Manifest]
	_, recovery := r.heldPins[g.Recovery]
	return query || recovery
}

func (s *s3ReadSource) addExpiryRoot(ctx context.Context, prefix, owner, root string, pins map[string]struct{}) error {
	c, err := s.readCatalogRoot(ctx, prefix, root)
	if err != nil {
		return err
	}
	i, ok := c.owner(owner)
	if !ok {
		return nil
	}
	for _, g := range c.Owners[i].Generations {
		pins[g.Manifest] = struct{}{}
		if g.Recovery != "" {
			pins[g.Recovery] = struct{}{}
		}
		if len(pins) > catalogExpiryReachable {
			return errors.New("catalog expiry reachability exceeds inventory limit")
		}
	}
	return nil
}

func (p *S3BlockPublisher) catalogExpiryGuard(prefix string, l *IntakeJournalLease) IntakeRetentionGuard {
	return func(ctx context.Context, visit func(context.Context, IntakeRetentionRoots) error) error {
		f := l.CheckpointFrontier()
		s := p.catalogReadback()
		c, err := s.committedCatalog(ctx, prefix, p.prefix)
		if err != nil {
			return err
		}
		receipt, err := s.readCatalogState(ctx, prefix)
		if err != nil {
			return err
		}
		if receipt.etag == "" || !f.Base.Catalog.valid(f.Base.Through) {
			return ErrS3CatalogCoverage
		}
		if err := s.verifyCatalogAnchor(ctx, prefix, c, f.Owner, f.Base.Catalog); err != nil {
			return err
		}
		if err := s.verifyCatalogFloor(ctx, prefix, receipt.state, c.root); err != nil {
			return err
		}
		owner := hex.EncodeToString(f.Owner[:])
		i, found := c.root.owner(owner)
		if !found || c.root.Owners[i].RetainedBeforeMS > f.RetainedBeforeMS {
			return ErrS3CatalogCoverage
		}
		expiry := catalogExpiryRoots{
			current: c.root.Owners[i], ownerBound: f.RetainedBeforeMS, heldPins: make(map[string]struct{}),
			dedicated: len(c.root.Owners) == 1,
		}
		for _, g := range expiry.current.Generations {
			expiry.heldPins[g.Manifest] = struct{}{}
			if g.Recovery != "" {
				expiry.heldPins[g.Recovery] = struct{}{}
			}
		}
		rootPrefix := catalogRoot + prefix + "/root/"
		recoveryPrefix := catalogRoot + prefix + "/retirement/" + owner + "/"
		shardPrefix := "prom-pub-v1/" + hex.EncodeToString([]byte(catalogShard(prefix, owner, catalogGeneration{})))
		recovery := hex.EncodeToString(f.Base.Catalog.Root[:])
		held := map[string]struct{}{rootPrefix + c.pointer.Root: {}, rootPrefix + recovery: {}}
		// The current root's ranges are checked in covers. Never infer
		// the former writer's dependencies from that newer query view.
		external := map[string]struct{}{recovery: {}}
		inventories := make(map[string]struct{})
		if floor := receipt.state.Floor.Root; floor != "" {
			held[rootPrefix+floor] = struct{}{}
			external[floor] = struct{}{}
		}
		maps.DeleteFunc(receipt.state.Holds, func(_ string, h catalogHold) bool {
			if !h.Until.IsZero() && receipt.now.After(h.Until) {
				return true
			}
			for _, key := range h.Keys {
				held[key] = struct{}{}
				if pin, ok := strings.CutPrefix(key, recoveryPrefix); ok {
					inventories[pin] = struct{}{}
				}
				if path, ok := strings.CutPrefix(key, shardPrefix); ok {
					name, _, _ := strings.Cut(path, "/")
					pin, err := hex.DecodeString(name)
					if err == nil && validRetentionDigest(string(pin)) {
						expiry.heldPins[string(pin)] = struct{}{}
					}
				}
				root, ok := strings.CutPrefix(key, rootPrefix)
				// Reader leases already enumerate the exact graph they
				// mounted. External callers may supply a root alone.
				if ok && h.Kind != catalogHoldReader {
					external[root] = struct{}{}
				}
			}
			return false
		})
		delete(external, c.pointer.Root)
		if len(external)+len(inventories) > catalogExpiryExternalRoots {
			return errors.New("too many catalog roots or recovery inventories held for expiry")
		}
		for root := range external {
			if err := s.addExpiryRoot(ctx, prefix, owner, root, expiry.heldPins); err != nil {
				return err
			}
		}
		// A draft can predate the addition of a canonical recovery
		// inventory. A hold on that inventory protects its query shard too.
		for pin := range inventories {
			inventory, err := s.readCatalogSealInventory(ctx, prefix, owner, catalogGeneration{Recovery: pin})
			if err != nil {
				return err
			}
			expiry.heldPins[inventory.Query] = struct{}{}
		}
		if len(expiry.heldPins) > catalogExpiryReachable {
			return errors.New("catalog expiry reachability exceeds inventory limit")
		}
		digest := sha256.Sum256([]byte(receipt.state.Revision))
		return s.withCatalogFence(ctx, prefix, p.prefix, receipt, func(call context.Context, fence *catalogFence) error {
			if err := s.catalogStillCurrent(call, prefix, c); err != nil {
				return err
			}
			if l.CheckpointFrontier().Base != f.Base {
				return ErrIntakeJournalConflict
			}
			if expiry.current.RetainedBeforeMS > 0 {
				if err := p.verifyCatalogRetiredMarker(call, prefix); err != nil {
					return err
				}
				// Recover a lost final floor update without treating its
				// old root as unreachable in this batch.
				if fence.state.Floor.Root != c.pointer.Root {
					if err := fence.advanceFloor(call, c.pointer); err != nil {
						return err
					}
				}
			}
			return visit(call, IntakeRetentionRoots{Digest: digest, Held: held, Catalog: f.Base.Catalog,
				CatalogThrough: expiry.current.LooseAfter, expiry: &expiry})
		})
	}
}

// ReanchorExpiredCatalog releases an old recovery root in a separate CAS.
// Verify the replacement's existing checkpoint and seal image before
// adopting it. A reader or copy can independently retain the former root.
func (p *S3BlockPublisher) ReanchorExpiredCatalog(ctx context.Context, r *IntakeReclaimer,
	verify func(context.Context, IntakeCheckpointBase) (v2part.Digest, error),
) error {
	r.sweepMu.Lock()
	defer r.sweepMu.Unlock()
	f, prefix := r.lease.CheckpointFrontier(), r.expiryCatalog
	if f.RetainedBeforeMS == 0 {
		return nil
	}
	s := p.catalogReadback()
	c, err := s.committedCatalog(ctx, prefix, p.prefix)
	if err != nil {
		return err
	}
	next := c.anchor(prefix, f.Owner)
	if next == f.Base.Catalog {
		return nil
	}
	owner := hex.EncodeToString(f.Owner[:])
	i, found := c.root.owner(owner)
	if !found || c.root.Owners[i].RetainedBeforeMS == 0 {
		return nil
	}
	if err := s.verifyCatalogAnchor(ctx, prefix, c, f.Owner, f.Base.Catalog); err != nil {
		return err
	}
	old, err := s.readCatalogRoot(ctx, prefix, hex.EncodeToString(f.Base.Catalog.Root[:]))
	if err != nil {
		return err
	}
	j, _ := old.owner(owner)
	removed := slices.ContainsFunc(old.Owners[j].Generations, func(g catalogGeneration) bool {
		_, retained := c.root.Owners[i].generation(g.Last)
		return !retained
	})
	if !removed {
		return nil
	}
	base := f.Base
	base.Catalog = next
	if seal, err := verify(ctx, base); err != nil || seal == (v2part.Digest{}) {
		return errors.Join(ErrS3CatalogCoverage, err)
	}
	if err := s.verifyCatalogClosure(ctx, prefix, c, f.Owner, nil); err != nil {
		return err
	}
	receipt, err := s.readCatalogState(ctx, prefix)
	if err != nil {
		return err
	}
	if receipt.etag == "" {
		return ErrS3CatalogCoverage
	}
	if err := s.verifyCatalogFloor(ctx, prefix, receipt.state, c.root); err != nil {
		return err
	}
	return s.withCatalogFence(ctx, prefix, p.prefix, receipt, func(call context.Context, _ *catalogFence) error {
		if err := s.catalogStillCurrent(call, prefix, c); err != nil {
			return err
		}
		return r.lease.replaceExpiredCatalogAnchor(call, f, next)
	})
}

// StageCatalogOrphanRoots finds old root documents, including a root PUT
// whose pointer CAS was interrupted. Root plans use the same grace and
// fenced deletes as generation plans, starting after the last root releases.
func (r *IntakeReclaimer) StageCatalogOrphanRoots(ctx context.Context) error {
	r.sweepMu.Lock()
	defer r.sweepMu.Unlock()
	if err := r.verifyBucket(ctx); err != nil {
		return err
	}
	f := r.lease.CheckpointFrontier()
	prefix := catalogRoot + r.expiryCatalog + "/root/"
	var seen int
	err := r.list(ctx, prefix, r.orphanRootCursor, func(obj types.Object) (bool, error) {
		if seen == catalogExpiryOrphanBatch {
			return false, nil
		}
		seen++
		key := aws.ToString(obj.Key)
		root := strings.TrimPrefix(key, prefix)
		if validRetentionDigest(root) {
			err := r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
				if _, held := roots.Held[key]; held || roots.expiry == nil || !roots.expiry.dedicated || roots.expiry.current.RetainedBeforeMS == 0 {
					return nil
				}
				err := r.addRetiredKey(call, key, func(ref intakeDeleteKey) error {
					return r.writePlan(call, f.Base, intakeDeletePlan{Version: 2, Scope: r.binding, Owner: r.owner,
						Expiry: &catalogExpiryIdentity{OrphanRoot: root}, Grace: intakeRetentionMinimumGrace + r.timeout,
						Keys: []intakeDeleteKey{ref}})
				})
				if errors.Is(err, fs.ErrNotExist) {
					return nil
				}
				return err
			})
			if err != nil {
				return false, fmt.Errorf("collect orphan catalog root %q: %w", key, err)
			}
		}
		r.orphanRootCursor = key
		return true, nil
	})
	if err == nil && seen < catalogExpiryOrphanBatch {
		r.orphanRootCursor = ""
	}
	return err
}
