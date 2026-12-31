package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// The catalog pins the exact original object identities and the canonical
// recovery manifest. The query generation already owns identical data,
// indexes and descriptors. Only the canonical manifest and its sidecars
// need additional copies in that generation.
type catalogSealInventory struct {
	Canonical string
	Query     string
	Keys      []intakeDeleteKey
}

func catalogSealInventoryKey(prefix, owner, pin string) string {
	return catalogRoot + prefix + "/retirement/" + owner + "/" + pin
}

func (s *s3ReadSource) checkUnmanagedSealPublication(ctx context.Context, prefix string) error {
	key := sealCommitRoot + prefix + "/" + catalogRetiredMarker
	_, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &s.bucket, Key: &key})
	var response *smithyhttp.ResponseError
	if errors.As(err, &response) && response.HTTPStatusCode() == http.StatusNotFound {
		return nil
	}
	return errors.Join(ErrIntakeFenced, err)
}

// Capture sizes from the authenticated source plan, and conditional-delete
// identities from the exact objects. No prefix scan can add a candidate.
func (p *S3BlockPublisher) captureCatalogSeal(ctx context.Context, prefix, owner string, g catalogGeneration,
	source string, pin v2part.Digest, raw []byte, m floatSealManifest,
) (string, error) {
	shard := catalogShard(prefix, owner, g)
	want, err := p.source.catalogSealObjects(ctx, source, pin, raw, m, func(kind string, ref blob) error {
		key := s3ObjectKey(source, kind, ref.SHA256)
		copyKey := s3ObjectKey(shard, kind, ref.SHA256)
		if err := p.copyCatalogObject(ctx, key, copyKey); err != nil {
			return err
		}
		return p.source.verifyCatalogSidecar(ctx, copyKey, ref)
	})
	if err != nil {
		return "", err
	}
	inventory := catalogSealInventory{Canonical: hex.EncodeToString(pin[:]), Query: g.Manifest,
		Keys: make([]intakeDeleteKey, 0, len(want))}
	for key, object := range want {
		if err := p.reclaim.addRetiredKey(ctx, key, func(ref intakeDeleteKey) error {
			if ref.Bytes != object.Bytes {
				return fmt.Errorf("%w: seal object length changed for %q", ErrS3Corrupt, key)
			}
			ref.First, ref.Last = g.First, g.Last
			inventory.Keys = append(inventory.Keys, ref)
			return nil
		}); err != nil {
			return "", err
		}
	}
	slices.SortFunc(inventory.Keys, func(a, b intakeDeleteKey) int { return strings.Compare(a.Key, b.Key) })
	if err := p.put(ctx, s3ObjectKey(shard, "manifest", pin), bytes.NewReader(raw), int64(len(raw)), pin); err != nil {
		return "", err
	}
	body, err := json.Marshal(inventory)
	if err != nil {
		return "", err
	}
	if len(body) > maxInventoryBytes {
		return "", fmt.Errorf("%w: seal retirement inventory exceeds size limit", ErrS3Corrupt)
	}
	digest := sha256.Sum256(body)
	name := hex.EncodeToString(digest[:])
	key := catalogSealInventoryKey(prefix, owner, name)
	return name, p.put(ctx, key, bytes.NewReader(body), int64(len(body)), digest)
}

// catalogSealObjects derives the canonical publication closure. Every key
// is scoped to the seal slot and constructed from authenticated metadata.
func (s *s3ReadSource) catalogSealObjects(ctx context.Context, slot string, pin v2part.Digest, raw []byte, m floatSealManifest,
	sidecar func(string, blob) error,
) (map[string]blob, error) {
	want := map[string]blob{
		slot:                               {Bytes: sha256.Size, SHA256: sha256.Sum256(pin[:])},
		s3ObjectKey(slot, "manifest", pin): {Bytes: uint64(len(raw)), SHA256: pin},
	}
	for _, name := range m.Parts {
		part, _ := catalogDigest(name)
		key := s3ObjectKey(slot, "descriptor", part)
		descriptor, err := s.readPinned(ctx, pin, key, part, maxDescriptorBytes)
		if err != nil {
			return nil, err
		}
		d, err := parsePartDescriptor(descriptor)
		if err != nil || d.Source != m.Source {
			return nil, errors.Join(ErrS3Corrupt, err)
		}
		want[key] = blob{Bytes: uint64(len(descriptor)), SHA256: part}
		want[s3ObjectKey(slot, "data", d.Files[0].SHA256)] = d.Files[0]
		want[s3ObjectKey(slot, "index", d.Files[1].SHA256)] = d.Files[1]
		if ref := d.FrameTable; ref != nil {
			want[s3ObjectKey(slot, "frames", ref.SHA256)] = *ref
		}
		for _, ref := range []struct {
			kind string
			blob blob
		}{{"membership", m.Membership[name]}, {"late", m.LateObjects[name]}} {
			if ref.blob == (blob{}) {
				continue
			}
			want[s3ObjectKey(slot, ref.kind, ref.blob.SHA256)] = ref.blob
			if sidecar != nil {
				if err := sidecar(ref.kind, ref.blob); err != nil {
					return nil, err
				}
			}
		}
	}
	return want, nil
}

func (s *s3ReadSource) verifyCatalogSidecar(ctx context.Context, key string, ref blob) error {
	size := int64(ref.Bytes)
	body, err := s.get(ctx, key, 0, 0, size)
	if err != nil {
		return err
	}
	hash := sha256.New()
	n, err := io.Copy(hash, io.LimitReader(body, size+1))
	if err = closeS3Body(body, err); err != nil {
		return err
	}
	if n != size || !bytes.Equal(hash.Sum(nil), ref.SHA256[:]) {
		return fmt.Errorf("%w: recovery sidecar differs for %q", ErrS3Corrupt, key)
	}
	return nil
}

func (s *s3ReadSource) readCatalogSealInventory(ctx context.Context, prefix, owner string, g catalogGeneration) (catalogSealInventory, error) {
	var inventory catalogSealInventory
	digest, ok := catalogDigest(g.Recovery)
	if !ok {
		return inventory, ErrS3CatalogCoverage
	}
	key := catalogSealInventoryKey(prefix, owner, g.Recovery)
	raw, err := s.readPinned(ctx, digest, key, digest, maxInventoryBytes)
	if err != nil {
		return inventory, err
	}
	if err := catalogJSON(raw, &inventory); err != nil {
		return inventory, err
	}
	_, canonical := catalogDigest(inventory.Canonical)
	_, query := catalogDigest(inventory.Query)
	if !canonical || !query || len(inventory.Keys) < 2 {
		return inventory, ErrS3Corrupt
	}
	return inventory, nil
}

func (p *S3BlockPublisher) catalogSealRecovery(ctx context.Context, prefix string, owner v2part.PartID,
	g catalogGeneration, inventory catalogSealInventory,
) (string, v2part.Digest, []byte, floatSealManifest, error) {
	identity := hex.EncodeToString(owner[:])
	shard := catalogShard(prefix, identity, catalogGeneration{Manifest: inventory.Query})
	pin, _ := catalogDigest(inventory.Canonical)
	raw, err := p.source.readPinned(ctx, pin, s3ObjectKey(shard, "manifest", pin), pin, maxInventoryBytes)
	if err != nil {
		return "", pin, nil, floatSealManifest{}, err
	}
	m, err := parseFloatSealManifest(raw, owner, g.First, g.Last, floatIntakeStream)
	if err != nil {
		return "", pin, nil, m, err
	}
	query, err := catalogSealManifest(m)
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(query)) != inventory.Query {
		return "", pin, nil, m, errors.Join(ErrS3Corrupt, err)
	}
	return shard, pin, raw, m, nil
}

// prepareCatalogSealRetirement also adopts catalogs published by an older
// owner. Backfill is limited to exact, unamended seal copies.
func (p *S3BlockPublisher) prepareCatalogSealRetirement(ctx context.Context, prefix string, l *IntakeJournalLease,
	frontier IntakeCheckpointFrontier,
) error {
	s := p.catalogReadback()
	c, err := s.committedCatalog(ctx, prefix, p.prefix)
	if err != nil {
		return err
	}
	owner := hex.EncodeToString(frontier.Owner[:])
	index, ok := c.root.owner(owner)
	if !ok || c.root.Owners[index].LooseAfter < frontier.Base.Through {
		return ErrS3CatalogCoverage
	}
	captured := 0
	pending := false
	for i, g := range c.root.Owners[index].Generations {
		if g.Last > frontier.Base.Through {
			break
		}
		if g.Recovery != "" {
			continue
		}
		if captured == catalogSealBatch {
			pending = true
			break
		}
		if !g.Seal || g.Revision != 1 || g.Last < frontier.Base.FirstLoose {
			return ErrS3CatalogCoverage
		}
		source := p.sealKey(frontier.Owner, g.Last)
		pin, err := s.readUploadSlot(ctx, source)
		if err != nil {
			return err
		}
		raw, err := s.readPinned(ctx, pin, s3ObjectKey(source, "manifest", pin), pin, maxInventoryBytes)
		if err != nil {
			return err
		}
		m, err := parseFloatSealManifest(raw, frontier.Owner, g.First, g.Last, floatIntakeStream)
		if err != nil {
			return err
		}
		query, err := catalogSealManifest(m)
		if err != nil || fmt.Sprintf("%x", sha256.Sum256(query)) != g.Manifest {
			return errors.Join(ErrS3Corrupt, err)
		}
		recovery, err := p.captureCatalogSeal(ctx, prefix, owner, g, source, pin, raw, m)
		if err != nil {
			return err
		}
		c.root.Owners[index].Generations[i].Recovery = recovery
		captured++
	}
	if captured != 0 {
		if err := p.commitCatalog(ctx, prefix, c.etag, c.root, l.CatalogCommitContext); err != nil {
			return err
		}
	}
	if pending {
		return fmt.Errorf("%w: more seal retirement inventories are needed", ErrS3Incomplete)
	}
	return nil
}

func (p *S3BlockPublisher) RetireCatalogSeals(ctx context.Context, prefix string, l *IntakeJournalLease,
	f IntakeCheckpointFrontier, seal v2part.Digest,
) error {
	if p.reclaim == nil || p.reclaim.sealCatalog != prefix || f.Base.Through == 0 || f.Base.FirstLoose == f.Base.Through+1 {
		return nil
	}
	if err := p.prepareCatalogSealRetirement(ctx, prefix, l, f); err != nil {
		return err
	}
	s := p.catalogReadback()
	c, err := s.committedCatalog(ctx, prefix, p.prefix)
	if err != nil {
		return err
	}
	if f.Base.Catalog != (IntakeCatalogAnchor{}) {
		if err := s.verifyCatalogAnchor(ctx, prefix, c, f.Owner, f.Base.Catalog); err != nil {
			return err
		}
	}
	next := f.Base
	next.Catalog, next.FirstLoose = c.anchor(prefix, f.Owner), f.Base.Through+1
	if !next.Valid() {
		return ErrS3CatalogCoverage
	}
	if err := p.VerifyRetiredCatalogSeals(ctx, prefix, f.Owner, next, seal); err != nil {
		return err
	}
	if err := p.reclaim.stageSeals(ctx, f, next, seal, c, prefix, s); err != nil {
		return err
	}
	// Drain this claim's publication before entering the short catalog fence.
	l.checkpoint.sealMu.Lock()
	defer l.checkpoint.sealMu.Unlock()
	return p.reclaim.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
		if roots.Catalog != next.Catalog || roots.SealThrough < next.Through {
			return ErrS3CatalogCoverage
		}
		if err := p.verifyCatalogRetiredMarker(call, prefix); err != nil {
			return err
		}
		return l.commitSealRetirement(call, f.Base, next, func(call context.Context) error {
			return s.catalogStillCurrent(call, prefix, c)
		})
	})
}

// Verify and use the exact catalog root from the transition, even if the
// current query root has since amended that range.
func (p *S3BlockPublisher) visitRetiredCatalogSeals(ctx context.Context, prefix string, owner v2part.PartID,
	base IntakeCheckpointBase, seal v2part.Digest,
	expiry func(),
	visit func(catalogGeneration, string, v2part.Digest, []byte, floatSealManifest) error,
) error {
	s := p.catalogReadback()
	root, err := s.readCatalogRoot(ctx, prefix, hex.EncodeToString(base.Catalog.Root[:]))
	if err != nil {
		return err
	}
	identity := hex.EncodeToString(owner[:])
	i, ok := root.owner(identity)
	if !ok || root.Seals != p.prefix || root.Owners[i].LooseAfter < base.Through ||
		base.Catalog.Scope != catalogScope(prefix, root.Seals) {
		return ErrS3CatalogCoverage
	}
	if expiry != nil && root.Owners[i].RetainedBeforeMS != 0 {
		expiry()
	}
	var through uint64
	for _, g := range root.Owners[i].Generations {
		if g.Last >= base.FirstLoose {
			break
		}
		inventory, err := s.readCatalogSealInventory(ctx, prefix, identity, g)
		if err != nil {
			return err
		}
		shard, pin, raw, m, err := p.catalogSealRecovery(ctx, prefix, owner, g, inventory)
		if err != nil {
			return err
		}
		if g.Last == base.Through && pin != seal {
			return fmt.Errorf("%w: full checkpoint seal differs from catalog recovery seal", ErrS3Corrupt)
		}
		if err := visit(g, shard, pin, raw, m); err != nil {
			return err
		}
		through = g.Last
	}
	if through+1 != base.FirstLoose {
		return ErrS3CatalogCoverage
	}
	return nil
}

func (p *S3BlockPublisher) RestoreRetiredCatalogSeals(ctx context.Context, prefix string, owner v2part.PartID,
	base IntakeCheckpointBase, seal v2part.Digest, archived uint64, dirFor func(uint64) string,
) (map[uint64]uint64, error) {
	var firstByLast map[uint64]uint64
	err := p.visitRetiredCatalogSeals(ctx, prefix, owner, base, seal, func() {
		firstByLast = make(map[uint64]uint64)
	},
		func(g catalogGeneration, shard string, pin v2part.Digest, raw []byte, m floatSealManifest) error {
			if firstByLast != nil {
				firstByLast[g.Last] = g.First
			}
			dir := dirFor(g.Last)
			if g.Last <= archived {
				local, err := OpenRetiredFloatSeal(dir, owner, g.First, g.Last)
				if err != nil {
					return err
				}
				if local.ManifestDigest() != pin {
					return errors.Join(ErrS3Corrupt, local.Close())
				}
				return local.Close()
			}
			return p.restoreIntakeSeal(ctx, dir, shard, owner, g.First, g.Last, pin, raw, m)
		})
	return firstByLast, err
}

func (p *S3BlockPublisher) VerifyRetiredCatalogSeals(ctx context.Context, prefix string, owner v2part.PartID,
	base IntakeCheckpointBase, seal v2part.Digest,
) error {
	s := p.catalogReadback()
	return p.visitRetiredCatalogSeals(ctx, prefix, owner, base, seal, nil,
		func(g catalogGeneration, shard string, pin v2part.Digest, _ []byte, m floatSealManifest) error {
			blocks, err := s.openFloatPublication(ctx, shard, pin, hex.EncodeToString(owner[:]), g.First, g.Last, floatIntakeStream)
			if err != nil {
				return err
			}
			if err := closeCatalogBlocks(blocks); err != nil {
				return err
			}
			for _, name := range m.Parts {
				for _, item := range []struct {
					kind string
					ref  blob
				}{{"membership", m.Membership[name]}, {"late", m.LateObjects[name]}} {
					if item.ref != (blob{}) {
						if err := s.verifyCatalogSidecar(ctx, s3ObjectKey(shard, item.kind, item.ref.SHA256), item.ref); err != nil {
							return err
						}
					}
				}
			}
			return nil
		})
}

func (r *IntakeReclaimer) stageSeals(ctx context.Context, before IntakeCheckpointFrontier, after IntakeCheckpointBase,
	seal v2part.Digest, catalog committedCatalog, prefix string, s *s3ReadSource,
) error {
	r.sweepMu.Lock()
	defer r.sweepMu.Unlock()
	observed, ownerRecord, err := r.observeOwner(ctx)
	if err != nil {
		return err
	}
	plan := intakeDeletePlan{Version: 1, Scope: r.binding, Owner: r.owner, Epoch: r.lease.CheckpointEpoch(),
		Before: before, After: after, Seal: seal, OwnerRecord: ownerRecord,
		Observed: observed, Grace: intakeRetentionMinimumGrace + r.timeout}
	if err := r.withRoots(ctx, func(_ context.Context, roots IntakeRetentionRoots) error {
		if roots.Catalog != after.Catalog || roots.SealThrough < after.Through {
			return ErrS3CatalogCoverage
		}
		plan.Roots = roots.Digest
		return nil
	}); err != nil {
		return err
	}
	if r.sealDraft.After == after && r.sealDraft.Before.Base == before.Base {
		plan = r.sealDraft
	} else {
		r.sealDraft = plan
	}
	owner := hex.EncodeToString(r.owner[:])
	i, found := catalog.root.owner(owner)
	if !found {
		return ErrS3CatalogCoverage
	}
	through := max(1, before.Base.FirstLoose) - 1
	for _, g := range catalog.root.Owners[i].Generations {
		if g.Last <= through {
			continue
		}
		if g.Last >= after.FirstLoose {
			break
		}
		if g.First != through+1 {
			return ErrS3CatalogCoverage
		}
		inventory, err := s.readCatalogSealInventory(ctx, prefix, owner, g)
		if err != nil {
			return err
		}
		canonical, _ := catalogDigest(inventory.Canonical)
		plan.SealSlot = r.scope.seals + sealSequence(g.Last)
		plan.SealManifest = s3ObjectKey(plan.SealSlot, "manifest", canonical)
		for batch := range slices.Chunk(inventory.Keys, retentionPlanKeys) {
			plan.Keys = batch
			if err := r.writePlan(ctx, before.Base, plan); err != nil {
				return err
			}
		}
		through = g.Last
	}
	if through+1 != after.FirstLoose {
		return ErrS3CatalogCoverage
	}
	return nil
}
