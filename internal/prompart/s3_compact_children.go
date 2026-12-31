package prompart

import (
	"context"
	"encoding/hex"
	"errors"
	"io/fs"
	"iter"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// The two current roots can differ when the primary has an unfinished
// suffix. Require the exact replacement and active merged generation in both.
func (r *IntakeReclaimer) compactChildCandidates(primary, mirror committedCatalog) iter.Seq2[catalogExpiryIdentity, catalogGeneration] {
	return func(yield func(catalogExpiryIdentity, catalogGeneration) bool) {
		if !r.managedExpiry.finalMirror || len(primary.root.Owners) != 1 || len(mirror.root.Owners) != 1 {
			return
		}
		a, b := primary.root.Owners[0], mirror.root.Owners[0]
		for i, replacement := range a.Replacements[:min(len(a.Replacements), len(b.Replacements))] {
			g := replacement.Merged
			_, here := compactGenerationIndex(a.Generations, g)
			_, there := compactGenerationIndex(b.Generations, g)
			if !here || !there || !sameCatalogReplacement(replacement, b.Replacements[i]) {
				continue
			}
			for _, child := range replacement.Children {
				local, _ := a.generation(child.Last)
				remote, _ := b.generation(child.Last)
				if local.Manifest == child.Manifest || remote.Manifest == child.Manifest || r.compactChildrenAbsent[child.Manifest] {
					continue
				}
				if !yield(catalogExpiryIdentity{First: child.First, Last: child.Last, Manifest: child.Manifest, Replacement: g.Manifest}, child) {
					return
				}
			}
		}
	}
}

func (r *IntakeReclaimer) compactChildrenReady(ctx context.Context, f IntakeCheckpointFrontier,
	roots IntakeRetentionRoots,
) (map[catalogExpiryIdentity]catalogGeneration, error) {
	p, m := roots.compact, r.managedExpiry
	// Recovery verification immediately before this visit records the primary
	// closure; the shared guard independently verifies the current mirror.
	verified := m.primaryClosure.latest.Load()
	if verified == nil || verified.Root != p.catalog.pointer.Root {
		return nil, nil
	}
	candidates := make(map[catalogExpiryIdentity]catalogGeneration)
	for child, g := range r.compactChildCandidates(p.catalog, p.destination) {
		candidates[child] = g
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	// Older owner checkpoints can still name children after both pointers advance.
	checked := map[v2part.Digest]bool{p.catalog.anchor(m.prefix, f.Owner).Root: true, {}: true}
	pins := make(map[string]struct{})
	add := func(base IntakeCheckpointBase) error {
		pin := base.Catalog.Root
		if checked[pin] {
			return nil
		}
		checked[pin] = true
		return p.fence.source.addExpiryRoot(ctx, m.prefix, hex.EncodeToString(f.Owner[:]), hex.EncodeToString(pin[:]), pins)
	}
	if err := add(f.Base); err != nil {
		return nil, err
	}
	for _, cohort := range p.fence.state.Compact.Committed {
		if err := add(cohort.Predecessor); err != nil {
			return nil, err
		}
	}
	for child := range candidates {
		if _, pinned := pins[child.Manifest]; pinned {
			delete(candidates, child)
		}
	}
	return candidates, nil
}

func (r *IntakeReclaimer) stageCompactChildren(ctx context.Context, f IntakeCheckpointFrontier, roots IntakeRetentionRoots,
	children map[catalogExpiryIdentity]catalogGeneration, planned map[catalogExpiryIdentity]struct{},
) error {
	p, m := roots.compact, r.managedExpiry
	source, owner := p.fence.source, p.catalog.root.Owners[0].Owner
	probed := 0
	for child, g := range children {
		if _, ok := planned[child]; ok {
			continue // Keep the original ETags, including quarantined plans.
		}
		held, err := r.compactExpiryHeld(ctx, roots, child)
		if err != nil {
			return err
		}
		if held {
			continue
		}
		probed++
		shard := catalogShard(m.prefix, owner, g)
		manifest := s3ObjectKey(shard, "manifest", mustCatalogPin(g.Manifest))
		if _, err := headRetentionObject(ctx, source.client, source.bucket, source.timeout, manifest); err != nil {
			if !errors.Is(err, fs.ErrNotExist) {
				return err
			}
			if r.compactChildrenAbsent == nil {
				r.compactChildrenAbsent = make(map[string]bool)
			}
			r.compactChildrenAbsent[g.Manifest] = true
		} else if err := r.stageCompactChild(ctx, f, roots, child, g, shard); err != nil {
			return err
		}
		if probed == catalogExpiryOrphanBatch/2 {
			break
		}
	}
	return nil
}

func (r *IntakeReclaimer) stageCompactChild(ctx context.Context, f IntakeCheckpointFrontier, roots IntakeRetentionRoots,
	child catalogExpiryIdentity, generation catalogGeneration, shard string,
) error {
	p, m := roots.compact, r.managedExpiry
	s := p.fence.source
	archive, err := s.readCompactArchive(ctx, m.prefix, p.catalog.root.Owners[0].Owner, generation, floatVerifyRetainedArchive)
	if err != nil {
		return err
	}
	plan := intakeDeletePlan{Version: 2, Scope: r.binding, Owner: r.owner, Expiry: &child,
		Grace: max(p.fence.state.Compact.Grace, intakeRetentionMinimumGrace+r.timeout)}
	seen := make(map[string]bool, len(archive.Objects))
	for j, object := range archive.Objects {
		key := archive.key(shard, j)
		if seen[key] {
			continue
		}
		ref, err := s.captureCompactExpiryKey(ctx, key)
		if err != nil {
			return err
		}
		if ref.Bytes != uint64(object.Size) {
			return ErrS3Corrupt
		}
		seen[key] = true
		plan.Keys = append(plan.Keys, ref)
	}
	return r.writePlan(ctx, f.Base, plan)
}
