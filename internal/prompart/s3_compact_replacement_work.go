package prompart

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
)

// CompactReplacementWork describes eligible archive inputs or the exact
// replacement that must finish before the catalog can advance again.
type CompactReplacementWork struct {
	Anchor    IntakeCatalogAnchor
	Inputs    []CompactArchiveIdentity
	Merged    CompactArchiveIdentity
	Published bool
	result    catalogGeneration
}

func (r *IntakeReclaimer) CompactReplacementWork(ctx context.Context) (work CompactReplacementWork, err error) {
	m := r.compact
	s := m.publisher.catalogReadback()
	current, err := s.committedCatalogMode(ctx, m.prefix, m.publisher.prefix, true)
	if err != nil {
		return work, err
	}
	receipt, err := s.readCatalogState(ctx, m.prefix)
	if err != nil {
		return work, err
	}
	proof := receipt.state.Compact
	if proof == nil || !proof.Ready || proof.ReadOnly || proof.Binding != r.binding || len(current.root.Owners) != 1 {
		return work, ErrS3CatalogCoverage
	}
	o := current.root.Owners[0]
	work.Anchor = current.anchor(m.prefix, r.owner)
	var pending *catalogReplacement
	var publishing bool
	for name, h := range receipt.state.Holds {
		publishing = publishing || h.Kind == catalogHoldPendingPublish
		if h.Replacement != nil {
			if pending != nil || name != compactPublishHoldPrefix+h.Replacement.Merged.Manifest {
				return work, ErrS3CatalogCoverage
			}
			pending = h.Replacement
		}
	}
	if current.root.replacesRoot(fmt.Sprintf("%x", proof.Base.Catalog.Root)) {
		published := &o.Replacements[len(o.Replacements)-1]
		if pending != nil && !sameCatalogReplacement(*pending, *published) {
			return work, ErrS3CatalogCoverage
		}
		pending, work.Published = published, true
	}
	if pending != nil {
		if !work.Published && pending.Previous != current.pointer.Root {
			return work, ErrS3CatalogCoverage
		}
		work.Merged, work.result = pending.Merged.archiveIdentity(), pending.Merged
		for _, child := range pending.Children {
			work.Inputs = append(work.Inputs, child.archiveIdentity())
		}
	} else if !publishing && r.compactReplacementReady(proof, work.Anchor, 0) &&
		(m.finalMirror || m.destination == nil || proof.Mirror != nil && proof.Mirror.Root == current.pointer.Root) {
		start, through := 0, proof.LooseComplete
		if m.finalMirror {
			start, through = o.finalCompactPrefix(), work.Anchor.Through
		}
		for _, g := range o.Generations[start:] {
			if g.Last > through {
				break
			}
			work.Inputs = append(work.Inputs, g.archiveIdentity())
		}
	}
	return work, nil
}

func (r *IntakeReclaimer) compactReplacementReady(proof *compactProofRegistry, anchor IntakeCatalogAnchor, last uint64) bool {
	if proof == nil || proof.Binding != r.binding || proof.Base.Catalog != anchor || proof.Pending != "" || proof.Expiry != nil {
		return false
	}
	if r.compact.finalMirror {
		// The outstanding loose cohorts still name the children. They
		// can retire once the exact replacement covers them in the mirror.
		for _, cohort := range proof.Committed {
			if !cohort.ProofDone {
				return false
			}
		}
		return true
	}
	return proof.LooseComplete >= last && len(proof.Committed) == 0
}

// RestoreCompactReplacement finishes any hold left after the primary CAS
// and restores its exact active generation through the recovery path.
func (r *IntakeReclaimer) RestoreCompactReplacement(ctx context.Context, dir string, work CompactReplacementWork) error {
	m, owner := r.compact, fmt.Sprintf("%x", r.owner)
	if err := m.publisher.finishCompactPublication(ctx, m.prefix, owner, work.result, nil); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dir), 0700); err != nil {
		return err
	}
	return m.publisher.restoreCompactCheckpointArchive(ctx, m.prefix, owner, r.owner, work.result, dir, false)
}
