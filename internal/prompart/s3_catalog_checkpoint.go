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
	"math"
	"os"
	"slices"

	"github.com/go-graphite/go-carbon/internal/v2part"
)

func compactCatalogManifest(m floatSealManifest) ([]byte, error) {
	m.VerifiedArchive = nil
	raw, err := json.Marshal(m)
	return append(raw, '\n'), err
}

// CompactCheckpointAnchor selects the append-only root for a full owner
// checkpoint. CommitCatalogCheckpointBase verifies its closure and rechecks
// the pointer before installing the owner record.
func (p *S3BlockPublisher) CompactCheckpointAnchor(ctx context.Context, prefix string, owner v2part.PartID) (IntakeCatalogAnchor, error) {
	c, err := p.catalogReadback().committedCatalogMode(ctx, prefix, p.prefix, true)
	if err != nil {
		return IntakeCatalogAnchor{}, err
	}
	return c.anchor(prefix, owner), nil
}

// RestoreCompactCheckpointArchives verifies the pinned catalog and its
// append-only successor. It restores only this owner's archives. A successor
// ahead of the pinned boundary supplies query data but does not retire loose
// dependencies before the owner CAS.
func (p *S3BlockPublisher) RestoreCompactCheckpointArchives(ctx context.Context, prefix string, owner v2part.PartID,
	checkpoint uint64, anchor IntakeCatalogAnchor, dir func(uint64) string,
) (uint64, map[string]int64, error) {
	if !validBlockUploadsPrefix(prefix) {
		return 0, nil, fmt.Errorf("%w: owner checkpoint requires its compact catalog", ErrS3CatalogCoverage)
	}
	s := p.catalogReadback()
	c, err := s.committedCatalogMode(ctx, prefix, p.prefix, true)
	if err != nil {
		return 0, nil, err
	}
	current := c.anchor(prefix, owner)
	if anchor != (IntakeCatalogAnchor{}) {
		if err := s.verifyCatalogAnchor(ctx, prefix, c, owner, anchor); err != nil {
			return 0, nil, err
		}
	}
	if current.Through == 0 || current.Through > checkpoint {
		return 0, nil, fmt.Errorf("%w: compact catalog frontier %d disagrees with checkpoint %d", ErrS3CatalogCoverage, current.Through, checkpoint)
	}
	name := hex.EncodeToString(owner[:])
	i, _ := c.root.owner(name)
	ends := make(map[string]int64)
	for _, g := range c.root.Owners[i].Generations {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
		if err := p.restoreCompactCheckpointArchive(ctx, prefix, name, owner, g, dir(g.Last)); err != nil {
			return 0, nil, err
		}
		for _, t := range g.Tenants {
			end := min(t.MaxMS, math.MaxInt64-1) + 1
			if previous, ok := ends[t.Tenant]; !ok || end > previous {
				ends[t.Tenant] = end
			}
		}
	}
	// Compact roots and their generations are immutable. An append by a
	// different owner need not restart this owner's archive downloads.
	return current.Through, ends, nil
}

func (p *S3BlockPublisher) restoreCompactCheckpointArchive(ctx context.Context, prefix, name string, owner v2part.PartID, g catalogGeneration, dir string) error {
	pin, _ := catalogDigest(g.Manifest)
	root, err := os.OpenRoot(dir)
	if err == nil {
		m, _, err := readFloatSealManifest(root, owner, g.First, g.Last, floatArchiveStream)
		if err = errors.Join(err, root.Close()); err != nil {
			return err
		}
		raw, err := compactCatalogManifest(m)
		if err != nil {
			return err
		}
		if sha256.Sum256(raw) != pin {
			return fmt.Errorf("%w: local archive %d differs from compact catalog", ErrS3Corrupt, g.Last)
		}
		// The normal local archive opener verifies cached parts and expiry.
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	shard := catalogShard(prefix, name, g)
	raw, err := p.source.readPinned(ctx, pin, s3ObjectKey(shard, "manifest", pin), pin, maxInventoryBytes)
	if err != nil {
		return err
	}
	m, err := parseFloatSealManifest(raw, owner, g.First, g.Last, floatArchiveStream)
	if err != nil {
		return err
	}
	canonical, err := compactCatalogManifest(m)
	if err != nil || sha256.Sum256(canonical) != pin {
		return fmt.Errorf("%w: invalid compact archive manifest %d", ErrS3Corrupt, g.Last)
	}
	return p.materializeIntakeSeal(ctx, dir, shard, pin, raw, m)
}

// VerifyCompactRecoveryBase verifies the recovery-required byte graph with
// a cache-empty client, including the still-loose interval F+1 through C.
// The loose interval above the compact frontier is a recovery dependency.
func (p *S3BlockPublisher) VerifyCompactRecoveryBase(ctx context.Context, prefix string, owner v2part.PartID,
	base IntakeCheckpointBase, checkpoint uint64, boundary v2part.Digest,
) error {
	s := p.catalogReadback()
	c, err := s.committedCatalogMode(ctx, prefix, p.prefix, true)
	if err != nil {
		return err
	}
	state, err := s.readCatalogState(ctx, prefix)
	if err != nil {
		return err
	}
	if !base.Valid() || !base.Compact || c.anchor(prefix, owner).Through > checkpoint ||
		base.Through > checkpoint || state.state.Compact == nil || state.state.Compact.Owner != owner {
		return ErrS3CatalogCoverage
	}
	if err := s.verifyManagedCompactRoot(ctx, prefix, state.state, c.root, true); err != nil {
		return err
	}
	if err := s.verifyCatalogAnchor(ctx, prefix, c, owner, base.Catalog); err != nil {
		return err
	}
	name := hex.EncodeToString(owner[:])
	for _, g := range c.root.Owners[0].Generations {
		pin, _ := catalogDigest(g.Manifest)
		shard := catalogShard(prefix, name, g)
		blocks, err := s.openFloatPublicationMode(ctx, shard, pin, name, g.First, g.Last, g.stream(), true)
		if err != nil {
			return err
		}
		if !slices.Equal(catalogTenants(blocks), g.Tenants) {
			return errors.Join(ErrS3Corrupt, closeCatalogBlocks(blocks))
		}
		if err := closeCatalogBlocks(blocks); err != nil {
			return err
		}
	}
	// The catalog may be ahead of the owner-pinned F. Keep verifying
	// canonical dependencies until the owner actually advances that pin.
	first := base.FirstLoose
	if first <= checkpoint {
		seals, err := p.ListIntakeSealTail(ctx, owner, first-1)
		if err != nil {
			return err
		}
		for _, last := range seals {
			if last > checkpoint {
				break
			}
			if first <= base.Through && last > base.Through {
				return ErrS3CatalogCoverage
			}
			key := p.sealKey(owner, last)
			pin, err := s.readUploadSlot(ctx, key)
			if err != nil {
				return err
			}
			if last == base.Through && pin != boundary {
				return ErrS3Corrupt
			}
			blocks, err := s.openFloatPublicationMode(ctx, key, pin, name, first, last, floatIntakeStream, true)
			if err != nil {
				return err
			}
			if err := closeCatalogBlocks(blocks); err != nil {
				return err
			}
			first = last + 1
		}
		if first != checkpoint+1 {
			return ErrS3CatalogCoverage
		}
	}
	return s.catalogStillCurrent(ctx, prefix, c)
}

func (s *s3ReadSource) verifyFloatRecoveryPart(ctx context.Context, key string, d partDescriptor, membership, late blob) error {
	// The uncached part open authenticated the index and data frames.
	minimum := uint64(len(ownerMembershipMagic))
	if membership != (blob{}) && (membership.Bytes < minimum || d.SourceRows > membership.Bytes-minimum) {
		return ErrS3Corrupt
	}
	for _, entry := range [...]struct {
		kind string
		blob blob
	}{{"membership", membership}, {"late", late}} {
		ref := entry.blob
		if ref == (blob{}) {
			continue
		}
		object := s3ObjectKey(key, entry.kind, ref.SHA256)
		body, err := s.get(ctx, object, 0, 0, int64(ref.Bytes))
		if err != nil {
			return err
		}
		hash := sha256.New()
		got, err := io.Copy(hash, io.LimitReader(body, int64(ref.Bytes)+1))
		if err := closeS3Body(body, err); err != nil {
			return err
		}
		if uint64(got) != ref.Bytes || !bytes.Equal(hash.Sum(nil), ref.SHA256[:]) {
			return fmt.Errorf("%w: compact recovery object %q differs", ErrS3Corrupt, object)
		}
	}
	return nil
}
