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
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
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
	checkpoint uint64, anchor IntakeCatalogAnchor, retainedBeforeMS int64, dir func(uint64) string,
) (uint64, map[string]int64, map[uint64]struct{}, error) {
	if !validBlockUploadsPrefix(prefix) {
		return 0, nil, nil, fmt.Errorf("%w: owner checkpoint requires its compact catalog", ErrS3CatalogCoverage)
	}
	s := p.catalogReadback()
	c, err := s.committedCatalogMode(ctx, prefix, p.prefix, true)
	if err != nil {
		return 0, nil, nil, err
	}
	current := c.anchor(prefix, owner)
	if anchor != (IntakeCatalogAnchor{}) {
		if err := s.verifyCatalogAnchor(ctx, prefix, c, owner, anchor); err != nil {
			return 0, nil, nil, err
		}
	}
	if current.Through == 0 || current.Through > checkpoint {
		return 0, nil, nil, fmt.Errorf("%w: compact catalog frontier %d disagrees with checkpoint %d", ErrS3CatalogCoverage, current.Through, checkpoint)
	}
	name := hex.EncodeToString(owner[:])
	i, _ := c.root.owner(name)
	o := c.root.Owners[i]
	if o.RetainedBeforeMS > retainedBeforeMS {
		return 0, nil, nil, ErrS3CatalogCoverage
	}
	ends := make(map[string]int64)
	maps.Copy(ends, o.SealedEnds)
	var kept map[uint64]struct{}
	if o.RetainedBeforeMS != 0 {
		state, err := s.readCatalogState(ctx, prefix)
		if err != nil {
			return 0, nil, nil, err
		}
		if err := s.verifyManagedCompactRoot(ctx, prefix, state.state, c.root, true); err != nil {
			return 0, nil, nil, err
		}
		kept = make(map[uint64]struct{}, len(o.Generations))
	}
	for _, g := range o.Generations {
		if err := ctx.Err(); err != nil {
			return 0, nil, nil, err
		}
		if err := p.restoreCompactCheckpointArchive(ctx, prefix, name, owner, g, dir(g.Last), kept != nil); err != nil {
			return 0, nil, nil, err
		}
		if kept != nil {
			if err := s.verifyCompactRecoveryGeneration(ctx, prefix, name, g, nil); err != nil {
				return 0, nil, nil, err
			}
			kept[g.Last] = struct{}{}
		}
		for _, t := range g.Tenants {
			end := min(t.MaxMS, math.MaxInt64-1) + 1
			if previous, ok := ends[t.Tenant]; !ok || end > previous {
				ends[t.Tenant] = end
			}
		}
	}
	// Managed omission can change the visible extent during an open.
	if kept != nil {
		if err := s.catalogStillCurrent(ctx, prefix, c); err != nil {
			return 0, nil, nil, err
		}
	}
	return current.Through, ends, kept, nil
}

func (p *S3BlockPublisher) restoreCompactCheckpointArchive(ctx context.Context, prefix, name string, owner v2part.PartID, g catalogGeneration, dir string, strict bool) error {
	pin, _ := catalogDigest(g.Manifest)
	root, err := os.OpenRoot(dir)
	if err == nil {
		m, _, readErr := readFloatSealManifest(root, owner, g.First, g.Last, floatArchiveStream)
		readErr = errors.Join(readErr, root.Close())
		if readErr == nil {
			raw, err := compactCatalogManifest(m)
			readErr = err
			if readErr == nil && sha256.Sum256(raw) != pin {
				readErr = fmt.Errorf("%w: local archive %d differs from compact catalog", ErrS3Corrupt, g.Last)
			}
		}
		if readErr == nil && strict {
			view, err := OpenFloatArchive(ctx, dir, owner, g.First, g.Last, false)
			readErr = errors.Join(err, view.Close())
			if readErr == nil && !view.ExpiredParts().Empty() {
				readErr = ErrS3CatalogCoverage
			}
		}
		if readErr == nil || !strict {
			return readErr
		}
		if err := QuarantineCompactCache(dir); err != nil {
			return errors.Join(readErr, err)
		}
		err = os.ErrNotExist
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

// CompactRecoveryVerification holds the archive closures authenticated by the
// current owner. Its zero value requires a full walk. Callers keep it in memory
// and install a new value only after the full recovery check and owner commit.
type CompactRecoveryVerification struct {
	publisher *S3BlockPublisher
	prefix    string
	owner     v2part.PartID
	archives  map[string]verifiedCompactArchive
}

type verifiedCompactArchive struct {
	generation catalogGeneration
	objects    []compactRecoveryObject
}

type compactRecoveryObject struct {
	key  string
	size int64
	pin  v2part.Digest
}

// VerifyCompactRecoveryBase verifies the recovery-required byte graph, including
// the still-loose interval F+1 through C. With a previous verification, retained
// archive objects can be rechecked by checksum and size. A nil verification
// requires fresh body reads and is used before reclaim.
func (p *S3BlockPublisher) VerifyCompactRecoveryBase(ctx context.Context, prefix string, owner v2part.PartID,
	base IntakeCheckpointBase, checkpoint uint64, boundary v2part.Digest, retainedBeforeMS int64,
	verification *CompactRecoveryVerification,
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
	if c.root.Owners[0].RetainedBeforeMS > retainedBeforeMS {
		return ErrS3CatalogCoverage
	}
	if err := s.verifyCatalogAnchor(ctx, prefix, c, owner, base.Catalog); err != nil {
		return err
	}
	name := hex.EncodeToString(owner[:])
	var previous, next map[string]verifiedCompactArchive
	if verification != nil {
		if verification.publisher == p && verification.prefix == prefix && verification.owner == owner {
			previous = verification.archives
		}
		next = make(map[string]verifiedCompactArchive, len(c.root.Owners[0].Generations))
	}
	if err := s.verifyCompactRecoveryArchives(ctx, prefix, name, c.root.Owners[0].Generations, previous, next); err != nil {
		return err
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
	if err := s.catalogStillCurrent(ctx, prefix, c); err != nil {
		return err
	}
	if verification != nil {
		*verification = CompactRecoveryVerification{publisher: p, prefix: prefix, owner: owner, archives: next}
	}
	return nil
}

func (s *s3ReadSource) verifyCompactRecoveryArchives(ctx context.Context, prefix, name string, generations []catalogGeneration,
	previous, next map[string]verifiedCompactArchive,
) error {
	for _, g := range generations {
		archive, ok := previous[g.Manifest]
		if ok && len(archive.objects) != 0 && archive.generation.First == g.First && archive.generation.Last == g.Last &&
			slices.Equal(archive.generation.Tenants, g.Tenants) {
			if err := openLocalParts(ctx, len(archive.objects), func(ctx context.Context, i int) error {
				object := archive.objects[i]
				confirmed, err := s.confirmObjectChecksum(ctx, object.key, object.size, object.pin)
				if err != nil || confirmed {
					return err
				}
				return s.verifyCompactRecoveryObject(ctx, object)
			}); err != nil {
				return err
			}
			next[g.Manifest] = archive
			continue
		}
		var objects *[]compactRecoveryObject
		if next != nil {
			objects = &archive.objects
		}
		if err := s.verifyCompactRecoveryGeneration(ctx, prefix, name, g, objects); err != nil {
			return err
		}
		if next != nil {
			archive.generation = g
			next[g.Manifest] = archive
		}
	}
	return nil
}

func (s *s3ReadSource) verifyCompactRecoveryGeneration(ctx context.Context, prefix, name string, g catalogGeneration, objects *[]compactRecoveryObject) error {
	pin, _ := catalogDigest(g.Manifest)
	shard := catalogShard(prefix, name, g)
	blocks, err := s.openFloatPublicationWithVerification(ctx, shard, pin, name, g.First, g.Last, g.stream(), true, false, objects)
	if err != nil {
		return err
	}
	if !slices.Equal(catalogTenants(blocks), g.Tenants) {
		return errors.Join(ErrS3Corrupt, closeCatalogBlocks(blocks))
	}
	return closeCatalogBlocks(blocks)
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
		object := compactRecoveryObject{s3ObjectKey(key, entry.kind, ref.SHA256), int64(ref.Bytes), ref.SHA256}
		if err := s.verifyCompactRecoveryObject(ctx, object); err != nil {
			return err
		}
	}
	return nil
}

func (s *s3ReadSource) verifyCompactRecoveryObject(ctx context.Context, object compactRecoveryObject) error {
	body, err := s.get(ctx, object.key, 0, 0, object.size)
	if err != nil {
		return err
	}
	hash := sha256.New()
	got, err := io.Copy(hash, io.LimitReader(body, object.size+1))
	if err := closeS3Body(body, err); err != nil {
		return err
	}
	if got != object.size || !bytes.Equal(hash.Sum(nil), object.pin[:]) {
		return fmt.Errorf("%w: compact recovery object %q differs", ErrS3Corrupt, object.key)
	}
	return nil
}

// QuarantineCompactCache moves a local entry out of the committed inventory.
func QuarantineCompactCache(dir string) error {
	quarantine := filepath.Join(filepath.Dir(filepath.Dir(dir)), "stale-compact-cache")
	if err := os.MkdirAll(quarantine, 0700); err != nil {
		return err
	}
	staging, err := os.MkdirTemp(quarantine, filepath.Base(dir)+"-")
	if err != nil {
		return err
	}
	return os.Rename(dir, filepath.Join(staging, filepath.Base(dir)))
}

// RestoreCompactTailSeal checks the authoritative closure even if the
// local path exists. A mismatched cache can be replaced from that closure.
func (p *S3BlockPublisher) RestoreCompactTailSeal(ctx context.Context, dir string, owner v2part.PartID, first, last uint64) error {
	s, key := p.catalogReadback(), p.sealKey(owner, last)
	pin, err := s.readUploadSlot(ctx, key)
	if err != nil {
		return err
	}
	blocks, err := s.openFloatPublicationMode(ctx, key, pin, hex.EncodeToString(owner[:]), first, last, floatIntakeStream, true)
	if err := errors.Join(err, closeCatalogBlocks(blocks)); err != nil {
		return err
	}
	if _, err := os.Lstat(dir); err == nil {
		view, openErr := OpenFloatSeal(ctx, dir, owner, first, last, false)
		openErr = errors.Join(openErr, view.Close())
		if openErr == nil && view.ManifestDigest() == pin && view.ExpiredParts().Empty() {
			return nil
		}
		if err := QuarantineCompactCache(dir); err != nil {
			return errors.Join(openErr, err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return p.RestoreIntakeSeal(ctx, dir, owner, first, last)
}
