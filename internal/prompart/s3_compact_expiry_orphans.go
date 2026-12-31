package prompart

import (
	"context"
	"encoding/hex"
	"errors"
	"io/fs"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func (r *IntakeReclaimer) discardCompactExpiryDrafts(ctx context.Context, f IntakeCheckpointFrontier) error {
	return r.sweepCompactExpiryMetadata(ctx, f, false)
}

func (r *IntakeReclaimer) sweepCompactExpiryMetadata(ctx context.Context, f IntakeCheckpointFrontier, rootsEnabled bool) error {
	return r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
		p := roots.compact
		proof := p.fence.state.Compact
		if proof.Base != f.Base || proof.Pending != "" || proof.Expiry != nil && rootsEnabled {
			return nil
		}
		ready := p.fence.state.Floor.Root == p.catalog.pointer.Root &&
			proof.Mirror != nil && proof.Mirror.matches(p.destination, p.mirror) &&
			p.mirror.state.Floor.Root == p.destination.pointer.Root
		if rootsEnabled && !ready || !p.finalMirror && len(proof.Committed) != 0 {
			return nil
		}
		rootsEnabled = rootsEnabled && len(proof.Committed) == 0
		var children map[catalogExpiryIdentity]catalogGeneration
		if ready && p.finalMirror {
			var err error
			children, err = r.compactChildrenReady(call, f, roots)
			if err != nil {
				return err
			}
		}
		if rootsEnabled || len(children) != 0 {
			planned, err := r.plannedCompactExpiry(call)
			if err != nil {
				return err
			}
			if rootsEnabled {
				if err := r.stageCompactOrphanRoots(call, f, roots, planned); err != nil && !errors.Is(err, ErrIntakeStockCredit) {
					return err
				}
			}
			if err := r.stageCompactChildren(call, f, roots, children, planned); err != nil && !errors.Is(err, ErrIntakeStockCredit) {
				return err
			}
		}
		var visited int
		var acted bool
		err := r.list(call, r.planPrefix, r.expiryCursor, func(object types.Object) (bool, error) {
			if visited == catalogExpirySweepKeys {
				return false, nil
			}
			visited++
			key := aws.ToString(object.Key)
			id := r.deletePlanName(key)
			defer func() { r.expiryCursor = key }()
			if parent, suffix, ok := strings.Cut(id, "/"); ok && validRetentionDigest(parent) && (suffix == "mark" || suffix == "cursor") {
				parentKey := strings.TrimSuffix(key, "/"+suffix)
				if _, err := r.head(call, parentKey); !errors.Is(err, fs.ErrNotExist) {
					return true, err
				}
				acted = true
				return false, r.removeCompactExpiryMetadata(call, f.Base, parentKey, roots.Held)
			}
			if !validRetentionDigest(id) {
				return true, nil
			}
			plan, etag, err := r.readPlan(call, key, id)
			if err != nil {
				return false, err
			}
			g := *plan.Expiry
			identity := g.OrphanRoot
			switch {
			case g.Replacement != "":
				identity = g.Replacement
				if _, ok := children[g]; !ok {
					return true, nil
				}
			case identity == "":
				if proof.Expiry != nil || len(proof.Committed) != 0 {
					return true, nil
				}
				mark, _, cursor, err := r.readProgress(call, key, plan)
				if err != nil || cursor != "" || !mark.At.IsZero() {
					return true, err // Preserve any attempted generation evidence.
				}
				acted = true
				return false, r.finishPlan(call, f.Base, key, etag, roots.Held)
			default:
				current, _, _ := r.compactOrphanEndpoint(roots, g.Mirror)
				if !rootsEnabled || identity == current.pointer.Root || identity == hex.EncodeToString(f.Base.Catalog.Root[:]) {
					return true, nil
				}
			}
			held, err := r.compactExpiryHeld(call, roots, g)
			if held || err != nil {
				return true, err
			}
			done, err := r.sweepCompactExpiryPlan(call, f, roots, identity, key, plan)
			if errors.Is(err, errCompactExpiryQuarantined) {
				return true, nil
			}
			acted = acted || g.OrphanRoot != ""
			if err != nil || !done {
				return g.Replacement != "" && err == nil, err
			}
			return false, r.finishPlan(call, f.Base, key, etag, roots.Held)
		})
		if err == nil && !acted && visited < catalogExpirySweepKeys {
			r.expiryCursor = ""
		}
		return err
	})
}

func (r *IntakeReclaimer) compactOrphanEndpoint(roots IntakeRetentionRoots, mirror bool) (committedCatalog, *s3ReadSource, string) {
	p, m := roots.compact, r.managedExpiry
	if mirror {
		return p.destination, m.destination, m.copyPrefix
	}
	return p.catalog, p.fence.source, m.prefix
}

func (r *IntakeReclaimer) obsoleteCompactRoot(ctx context.Context, f IntakeCheckpointFrontier, roots IntakeRetentionRoots,
	g catalogExpiryIdentity, current committedCatalog, source *s3ReadSource, prefix string,
) (bool, error) {
	if g.OrphanRoot == current.pointer.Root || g.OrphanRoot == hex.EncodeToString(f.Base.Catalog.Root[:]) {
		return false, nil
	}
	held, err := r.compactExpiryHeld(ctx, roots, g)
	if err != nil || held {
		return false, err
	}
	old, err := source.readCatalogRoot(ctx, prefix, g.OrphanRoot)
	if err != nil {
		return false, err
	}
	// A staged successor is still retryable. Only a strict predecessor
	// can be collected here, with exactly the same monotonic rule as
	// publication, copy and recovery.
	return current.root.follows(old) && !old.follows(current.root), nil
}

func (r *IntakeReclaimer) plannedCompactExpiry(ctx context.Context) (map[catalogExpiryIdentity]struct{}, error) {
	// Keep the first captured ETag, even for quarantined roots. A later
	// scan must not authorize the replacement of the same key.
	planned := make(map[catalogExpiryIdentity]struct{})
	var visited int
	if err := r.list(ctx, r.planPrefix, "", func(object types.Object) (bool, error) {
		if visited == catalogExpirySweepKeys {
			return false, ErrS3CatalogCoverage
		}
		visited++
		key := aws.ToString(object.Key)
		id := r.deletePlanName(key)
		if validRetentionDigest(id) {
			plan, _, err := r.readPlan(ctx, key, id)
			if err != nil {
				return false, err
			}
			if plan.Expiry.OrphanRoot != "" || plan.Expiry.Replacement != "" {
				planned[*plan.Expiry] = struct{}{}
			}
		}
		return true, nil
	}); err != nil {
		return nil, err
	}
	return planned, nil
}

func (r *IntakeReclaimer) stageCompactOrphanRoots(ctx context.Context, f IntakeCheckpointFrontier, roots IntakeRetentionRoots,
	planned map[catalogExpiryIdentity]struct{},
) error {
	for i, mirror := range [...]bool{false, true} {
		current, source, prefix := r.compactOrphanEndpoint(roots, mirror)
		rootPrefix := catalogRoot + prefix + "/root/"
		seen := 0
		err := source.listCatalogPages(ctx, &s3.ListObjectsV2Input{
			Bucket: &source.bucket, Prefix: &rootPrefix, StartAfter: &r.compactOrphanCursors[i], MaxKeys: aws.Int32(catalogExpiryOrphanBatch / 2),
		}, true, func(page *s3.ListObjectsV2Output) error {
			for _, object := range page.Contents {
				if seen == catalogExpiryOrphanBatch/2 {
					break
				}
				key := aws.ToString(object.Key)
				if key <= r.compactOrphanCursors[i] || !strings.HasPrefix(key, rootPrefix) {
					return ErrS3CatalogCoverage
				}
				seen++
				r.compactOrphanCursors[i] = key
				id := strings.TrimPrefix(key, rootPrefix)
				if !validRetentionDigest(id) {
					continue
				}
				g := catalogExpiryIdentity{OrphanRoot: id, Mirror: mirror}
				if _, exists := planned[g]; exists {
					continue
				}
				ok, err := r.obsoleteCompactRoot(ctx, f, roots, g, current, source, prefix)
				if err != nil {
					return err
				}
				if !ok {
					continue
				}
				ref, err := source.captureCompactExpiryKey(ctx, key)
				if err != nil {
					return err
				}
				if err := r.writePlan(ctx, f.Base, intakeDeletePlan{
					Version: 2, Scope: r.binding, Owner: r.owner, Expiry: &g,
					Grace: max(roots.compact.fence.state.Compact.Grace, intakeRetentionMinimumGrace+r.timeout),
					Keys:  []intakeDeleteKey{ref},
				}); err != nil {
					return err
				}
				break // Stage at most one exact identity per endpoint and visit.
			}
			return nil
		})
		if err != nil {
			return err
		}
		if seen == 0 {
			r.compactOrphanCursors[i] = ""
		}
	}
	return nil
}
