package prompart

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"slices"
)

// PublishCompactReplacement publishes one closed archive span. The caller
// pins the local inputs of plan and supplies a fresh staging directory name
// for each attempt. A retry of an already published replacement only finishes
// its publication hold.
func (r *IntakeReclaimer) PublishCompactReplacement(ctx context.Context, dir string, plan FloatArchiveCompaction, expected IntakeCatalogAnchor, check func() (func(), error)) error {
	r.sweepMu.Lock()
	defer r.sweepMu.Unlock()
	m := r.compact
	first, last := plan.Ordinals()
	if m == nil || plan.source.Incarnation != r.owner || len(plan.children) < 2 || last > expected.Through {
		return ErrS3CatalogCoverage
	}
	p, prefix := m.publisher, m.prefix
	if expected.Scope != catalogScope(prefix, p.prefix) {
		return ErrS3CatalogCoverage
	}
	ctx, cancel := context.WithTimeout(ctx, p.limit)
	defer cancel()
	s := p.catalogReadback()
	current, err := s.committedCatalogMode(ctx, prefix, p.prefix, true)
	if err != nil {
		return err
	}
	if len(current.root.Owners) != 1 {
		return ErrS3CatalogCoverage
	}
	o := current.root.Owners[0]
	prior := fmt.Sprintf("%x", expected.Root)
	matches := func(g catalogGeneration, id CompactArchiveIdentity) bool { return g.archiveIdentity() == id }
	if current.anchor(prefix, r.owner) != expected {
		for _, published := range o.Replacements {
			if published.Previous == prior && published.Merged.First == first && published.Merged.Last == last &&
				slices.EqualFunc(published.Children, plan.children, matches) {
				return p.finishCompactPublication(ctx, prefix, o.Owner, published.Merged, nil)
			}
		}
		return ErrS3CatalogCoverage
	}
	i := slices.IndexFunc(o.Generations, func(g catalogGeneration) bool { return g.First == first })
	n := len(plan.children)
	if i < 0 || n > len(o.Generations)-i || !slices.EqualFunc(o.Generations[i:i+n], plan.children, matches) {
		return ErrS3CatalogCoverage
	}
	if m.finalMirror && i != o.finalCompactPrefix() {
		return FloatArchiveCompactionRefusal("earlier archive span is unfinished")
	}
	children := o.Generations[i : i+n]
	eligible := func(proof *compactProofRegistry) bool {
		return r.compactReplacementReady(proof, expected, last)
	}
	receipt, err := s.readCatalogState(ctx, prefix)
	if err != nil || !eligible(receipt.state.Compact) {
		return errors.Join(err, ErrS3CatalogCoverage)
	}
	for _, child := range children {
		if _, err := s.readCompactArchive(ctx, prefix, o.Owner, child, floatVerifyBodies); err != nil {
			return err
		}
	}
	archive, _, err := plan.Write(ctx, dir, false)
	tenants := catalogTenants(archive.blocks)
	if err := errors.Join(err, archive.Close()); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	raw, err := readInventoryFile(root, floatManifest, maxInventoryBytes)
	if err != nil {
		return err
	}
	pin := sha256.Sum256(raw)
	g := catalogGeneration{First: first, Last: last, Precedence: last, Revision: 1, Manifest: fmt.Sprintf("%x", pin), Tenants: tenants}
	replacement := catalogReplacement{Previous: prior, Children: children, Merged: g}
	if !replacement.valid() {
		return ErrS3CatalogCoverage
	}
	for _, hold := range receipt.state.Holds {
		if hold.Replacement != nil && !sameCatalogReplacement(*hold.Replacement, replacement) {
			return ErrS3CatalogCoverage
		}
	}
	inventory, err := parseFloatSealManifest(raw, r.owner, first, last, floatArchiveStream)
	if err != nil || pin != archive.ManifestDigest() {
		return errors.Join(err, ErrS3Corrupt)
	}
	shard := catalogShard(prefix, o.Owner, g)
	if err := p.holdCompactPublication(ctx, prefix, shard, pin, current.root, root, inventory, receipt, &replacement); err != nil {
		return err
	}
	ctx = context.WithValue(ctx, compactArchiveWriteKey{}, true)
	if err := p.putCatalogParts(ctx, root, shard, inventory.Parts, p.compactDataClass); err != nil {
		return err
	}
	verified := &verifiedCompactArchive{Bodies: true}
	observed, err := p.finishLocalCatalogArchive(ctx, root, dir, shard, pin, raw, inventory, pin, verified)
	if err != nil {
		return err
	}
	if !slices.Equal(observed, tenants) {
		return ErrS3CatalogCoverage
	}
	next, exact := o.applyReplacement(replacement)
	if !exact {
		return ErrS3CatalogCoverage
	}
	next.Replacements = append(slices.Clone(o.Replacements), replacement)
	successor := current.root
	successor.Owners = []catalogOwner{next}
	if err := r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
		pinned := roots.compact
		proof := pinned.fence.state.Compact
		if roots.Catalog != expected || pinned.catalog.etag != current.etag || !eligible(proof) ||
			!m.finalMirror && m.destination != nil && (pinned.destinationRoot != prior || proof.Mirror == nil || !proof.Mirror.matches(pinned.destination, pinned.mirror)) {
			return ErrS3CatalogCoverage
		}
		fence := func(ctx context.Context) (context.Context, context.CancelFunc, error) {
			unpin := func() {}
			if check != nil {
				var err error
				unpin, err = check()
				if err != nil {
					return nil, nil, err
				}
			}
			call, release, err := r.lease.CatalogCommitContext(ctx)
			if err != nil {
				unpin()
				return nil, nil, err
			}
			done := func() {
				release()
				unpin()
			}
			if r.lease.checkpoint.Base != proof.Base || r.lease.checkpoint.RetainedBeforeMS != o.RetainedBeforeMS {
				done()
				return nil, nil, ErrIntakeJournalConflict
			}
			return call, done, nil
		}
		_, err := p.publishCatalogRoot(call, prefix, current.etag, successor, fence)
		return err
	}); err != nil {
		return err
	}
	return p.finishCompactPublication(ctx, prefix, o.Owner, g, verified)
}
