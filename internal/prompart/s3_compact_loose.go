package prompart

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const compactLoosePlanKeys = 4096

// A plan covers one complete canonical seal inside this immutable archive.
// The manifest pin identifies the exact compact bytes required on both sides.
type compactLooseSeal struct {
	First, Last               uint64
	Manifest                  v2part.Digest
	ArchiveFirst, ArchiveLast uint64
	ArchiveManifest           string
}

func (r *IntakeReclaimer) captureCompactLoose(ctx context.Context, c committedCatalog, before, after IntakeCheckpointBase,
	archivePath func(uint64) string, add func(compactLooseSeal, []intakeDeleteKey) error,
) error {
	if r.compact.destination == nil || archivePath == nil || after.FirstLoose <= before.FirstLoose {
		return nil
	}
	p := r.compact.publisher
	s := p.catalogReadback()
	for _, g := range c.root.Owners[0].Generations {
		if g.Last < max(1, before.FirstLoose) {
			continue
		}
		if g.First < max(1, before.FirstLoose) || g.Last >= after.FirstLoose {
			return ErrS3CatalogCoverage
		}
		proof, err := r.compactArchiveSource(ctx, s, g, archivePath(g.Last))
		if err != nil {
			return err
		}
		if proof == nil {
			continue // An unproven historical archive remains charged.
		}
		ends, pins := proof.SealEnds, proof.SealPins
		first := g.First
		for i, last := range ends {
			slot := p.sealKey(r.owner, last)
			keys, key, err := s.captureCompactRetirementSeal(ctx, slot, nil, r.owner, first, last, pins[i])
			if err != nil {
				return fmt.Errorf("capture compact loose object %q: %w", key, err)
			}
			loose := compactLooseSeal{First: first, Last: last, Manifest: pins[i], ArchiveFirst: g.First,
				ArchiveLast: g.Last, ArchiveManifest: g.Manifest}
			if err := add(loose, keys); err != nil {
				return err
			}
			first = last + 1
		}
	}
	return nil
}

func (r *IntakeReclaimer) compactArchiveSource(ctx context.Context, s *s3ReadSource, g catalogGeneration,
	path string,
) (*verifiedFloatArchive, error) {
	m, err := localFloatGenerationManifest(path, r.owner, g.Last, floatArchiveStream)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	local := m.VerifiedArchive
	if local != nil {
		if err := verifyCompactArchiveManifest(m, g); err != nil {
			return nil, err
		}
	}
	if g.SourceProof == "" {
		if local == nil {
			return nil, nil
		}
		pins, err := r.compact.publisher.rebuildCompactArchiveProof(ctx, path, r.owner, g, local.SealEnds)
		if err != nil {
			return nil, err
		}
		local = &verifiedFloatArchive{Version: 1, SealEnds: local.SealEnds, SealPins: pins}
	} else if local == nil || len(local.SealPins) == 0 {
		// After a restart the local compact archive can lack its local
		// proof. The committed digest authenticates this exact slot list.
		proof := &verifiedFloatArchive{Version: 1}
		if err := s.walkCompactRetirementSlots(ctx, r.scope.seals, g.First-1, g.Last, func(key string, last uint64) error {
			if len(proof.SealEnds) == compactProofLimit {
				return ErrIntakeStockCredit
			}
			pin, err := s.readUploadSlot(ctx, key)
			if err != nil {
				return err
			}
			proof.SealEnds, proof.SealPins = append(proof.SealEnds, last), append(proof.SealPins, pin)
			return nil
		}); err != nil {
			return nil, err
		}
		local = proof
	}
	digest, err := local.sourceProof()
	if err != nil || !local.valid(g.First, g.Last) || g.SourceProof != "" && digest != g.SourceProof {
		return nil, errors.Join(err, ErrS3Corrupt)
	}
	seals := make([]CompactRetirementSeal, len(local.SealEnds))
	for i, last := range local.SealEnds {
		seals[i].Last = last
	}
	if err := s.checkCompactRetirementSlots(ctx, r.scope.seals, g.First-1, seals); err != nil {
		return nil, err
	}
	return local, nil
}

// Older local proofs contain boundaries only. Recreate the archive from the
// live canonical inputs and require the exact committed publication bytes.
func (p *S3BlockPublisher) rebuildCompactArchiveProof(ctx context.Context, path string, owner v2part.PartID,
	g catalogGeneration, ends []uint64,
) (_ []v2part.Digest, err error) {
	temp, err := os.MkdirTemp(filepath.Dir(path), ".compact-proof-")
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(temp)) }()
	seals := make([]FloatSeal, 0, len(ends))
	defer func() {
		for _, seal := range seals {
			err = errors.Join(err, seal.Close())
		}
	}()
	pins := make([]v2part.Digest, 0, len(ends))
	first := g.First
	for _, last := range ends {
		dir := filepath.Join(temp, sealSequence(last))
		if err := p.RestoreIntakeSeal(ctx, dir, owner, first, last); err != nil {
			return nil, err
		}
		seal, err := OpenFloatSeal(ctx, dir, owner, first, last, false)
		if err != nil {
			return nil, err
		}
		seals, pins = append(seals, seal), append(pins, seal.ManifestDigest())
		first = last + 1
	}
	rebuilt := filepath.Join(temp, "archive")
	view, _, err := PublishVerifiedFloatArchive(ctx, rebuilt, owner, g.First, g.Last, seals, ends, false, nil)
	if err != nil {
		return nil, err
	}
	if err := view.Close(); err != nil {
		return nil, err
	}
	return pins, VerifyBackfilledFloatArchive(path, rebuilt, owner, g.Last)
}

func (r *IntakeReclaimer) validCompactLoosePlan(plan intakeDeletePlan) bool {
	loose := plan.Compact.Loose
	if r.compact.destination == nil || loose == nil ||
		loose.First < max(1, plan.Before.Base.FirstLoose) || loose.First > loose.Last ||
		loose.ArchiveFirst < max(1, plan.Before.Base.FirstLoose) || loose.ArchiveFirst > loose.First ||
		loose.Last > loose.ArchiveLast || loose.ArchiveLast >= plan.After.FirstLoose ||
		loose.Manifest == (v2part.Digest{}) || !validRetentionDigest(loose.ArchiveManifest) ||
		len(plan.Keys) < 2 || len(plan.Keys) > compactLoosePlanKeys ||
		plan.SealSlot != r.compact.publisher.sealKey(r.owner, loose.Last) ||
		plan.SealManifest != s3ObjectKey(plan.SealSlot, "manifest", loose.Manifest) ||
		plan.Keys[0].Key != plan.SealSlot || plan.Keys[1].Key != plan.SealManifest {
		return false
	}
	if resume := plan.Compact.Resume; resume != nil && (plan.Supersedes == "" || resume.Next < 0 ||
		resume.Next >= len(plan.Keys) || resume.PageEnd != 0 && (resume.PageEnd <= resume.Next ||
		resume.PageEnd > len(plan.Keys) || resume.PageEnd-resume.Next > compactDeletePageLimit)) {
		return false
	}
	for i, ref := range plan.Keys {
		if ref.First != loose.First || ref.Last != loose.Last ||
			ref.ETag == "" || len(ref.ETag) > 256 || ref.Bytes == 0 || ref.SHA256 == nil ||
			*ref.SHA256 == (v2part.Digest{}) || ref.Increment != nil ||
			i != 0 && compactLooseKeyOrder(plan.SealSlot, plan.SealManifest, plan.Keys[i-1].Key, ref.Key) >= 0 {
			return false
		}
		switch i {
		case 0:
			if ref.Bytes != sha256.Size || *ref.SHA256 != sha256.Sum256(loose.Manifest[:]) {
				return false
			}
		case 1:
			if *ref.SHA256 != loose.Manifest {
				return false
			}
		default:
			kind, ordinal := r.scope.classify(ref.Key)
			switch {
			case ref.Key == s3ObjectKey(plan.SealSlot, "frames", *ref.SHA256):
			case ordinal == loose.Last && kind >= retentionDescriptor && kind <= retentionLate &&
				ref.Key == s3ObjectKey(plan.SealSlot, retentionKindNames[kind], *ref.SHA256):
			default:
				return false
			}
		}
	}
	return true
}

func (s compactProofRegistry) closedLooseKey(seals, key string) bool {
	if s.LooseClosed == 0 {
		return false
	}
	scope := newS3RetentionScope(&s3RetentionProof{owner: s.Owner, seals: seals})
	_, ordinal := scope.classify(key)
	if payload, found := strings.CutPrefix(key, s3PublicationRoot); ordinal == 0 && found {
		encoded, _, _ := strings.Cut(payload, "/")
		if shard, err := hex.DecodeString(encoded); err == nil {
			ordinal = retentionOrdinal(string(shard), scope.seals)
		}
	}
	return ordinal != 0 && ordinal <= s.LooseClosed
}

func compactLooseKeyOrder(slot, manifest, a, b string) int {
	if x, y := compactLooseKeyRank(slot, manifest, a), compactLooseKeyRank(slot, manifest, b); x != y {
		return x - y
	}
	return strings.Compare(a, b)
}

func compactLooseKeyRank(slot, manifest, key string) int {
	switch {
	case key == slot:
		return 0
	case key == manifest:
		return 1
	case strings.Contains(key, "/descriptor/"):
		return 2
	case strings.Contains(key, "/data/") || strings.Contains(key, "/index/"):
		return 3
	case strings.Contains(key, "/membership/"):
		return 4
	case strings.Contains(key, "/late/"):
		return 5
	default:
		return 6
	}
}

func compactLooseRootsReady(plan intakeDeletePlan, roots IntakeRetentionRoots) bool {
	proof := roots.compact.fence.state.Compact
	loose := plan.Compact.Loose
	finalMirror := roots.compact.finalMirror
	if proof.Base.FirstLoose <= loose.Last || proof.Mirror == nil ||
		!proof.Mirror.matches(roots.compact.destination, roots.compact.mirror) ||
		!matchesCompactLooseGeneration(roots.compact.catalog, loose, finalMirror) ||
		!matchesCompactLooseGeneration(roots.compact.destination, loose, finalMirror) {
		return false
	}
	for _, h := range roots.compact.fence.state.Holds {
		if h.Kind == CatalogHoldPendingCopy || h.Kind == catalogHoldPendingPublish {
			return false
		}
	}
	return true
}

func matchesCompactLooseGeneration(c committedCatalog, loose *compactLooseSeal, finalMirror bool) bool {
	if len(c.root.Owners) != 1 || c.root.Owners[0].LooseAfter < loose.ArchiveLast {
		return false
	}
	o := c.root.Owners[0]
	matches := func(g catalogGeneration) bool {
		return g.First == loose.ArchiveFirst && g.Last == loose.ArchiveLast && g.Manifest == loose.ArchiveManifest
	}
	if g, ok := o.generation(loose.ArchiveLast); ok && matches(g) {
		return true
	}
	if !finalMirror {
		return false
	}
	for _, replacement := range o.Replacements {
		if slices.ContainsFunc(replacement.Children, matches) {
			if g, ok := o.generation(replacement.Merged.Last); ok && sameCatalogGeneration(g, replacement.Merged) {
				return true
			}
		}
	}
	return false
}
