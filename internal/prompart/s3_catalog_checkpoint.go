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

// CompactArchiveIdentity pins the journal span and canonical query manifest.
type CompactArchiveIdentity struct {
	First, Last uint64
	Manifest    v2part.Digest
}

func (g catalogGeneration) archiveIdentity() CompactArchiveIdentity {
	return CompactArchiveIdentity{g.First, g.Last, mustCatalogPin(g.Manifest)}
}

// RestoreCompactCheckpointArchives verifies the pinned catalog and its
// successor. The path mapper receives each active archive's exact identity and
// whether it is a replacement. A successor ahead of the pinned boundary
// supplies query data without retiring loose dependencies before the owner CAS.
func (p *S3BlockPublisher) RestoreCompactCheckpointArchives(ctx context.Context, prefix string, owner v2part.PartID,
	checkpoint uint64, anchor IntakeCatalogAnchor, retainedBeforeMS int64, dir func(id CompactArchiveIdentity, replacement bool) string,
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
		floor, err := s.managedCompactFloor(ctx, prefix, state.state, c.root, true)
		if err != nil {
			return 0, nil, nil, err
		}
		if err := p.verifyCompactRecoveryClosure(ctx, s, prefix, c, owner, floor); err != nil {
			return 0, nil, nil, err
		}
		kept = make(map[uint64]struct{}, len(o.Generations))
	}
	merged := make(map[string]bool, len(o.Replacements))
	for _, replacement := range o.Replacements {
		merged[replacement.Merged.Manifest] = true
		if kept != nil {
			for _, child := range replacement.Children {
				kept[child.Last] = struct{}{}
			}
		}
	}
	for _, g := range o.Generations {
		if err := ctx.Err(); err != nil {
			return 0, nil, nil, err
		}
		keyed := merged[g.Manifest]
		path := dir(g.archiveIdentity(), keyed)
		if keyed {
			if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
				return 0, nil, nil, err
			}
		}
		if err := p.restoreCompactCheckpointArchive(ctx, prefix, name, owner, g, path, kept != nil); err != nil {
			return 0, nil, nil, err
		}
		if kept != nil {
			kept[g.Last] = struct{}{}
		}
		for _, t := range g.Tenants {
			end := min(t.MaxMS, math.MaxInt64-1) + 1
			if previous, ok := ends[t.Tenant]; !ok || end > previous {
				ends[t.Tenant] = end
			}
		}
	}
	// Omission and replacement can change the visible inventory at the same frontier.
	if kept != nil || len(merged) != 0 {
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

type compactRecoveryObject struct {
	key  string
	size int64
	pin  v2part.Digest
}

// VerifyCompactRecoveryBase verifies the recovery-required byte graph, including
// the still-loose interval F+1 through C. Compact archives can reuse structural
// verification, but the live tail is always read from the endpoint.
func (p *S3BlockPublisher) VerifyCompactRecoveryBase(ctx context.Context, prefix string, owner v2part.PartID,
	base IntakeCheckpointBase, checkpoint uint64, boundary v2part.Digest, retainedBeforeMS int64,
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
	floor, err := s.managedCompactFloor(ctx, prefix, state.state, c.root, true)
	if err != nil {
		return err
	}
	if c.root.Owners[0].RetainedBeforeMS > retainedBeforeMS {
		return ErrS3CatalogCoverage
	}
	if err := s.verifyCatalogAnchor(ctx, prefix, c, owner, base.Catalog); err != nil {
		return err
	}
	ctx, err = bindCompactCoverage(ctx, c, state, false)
	if err != nil {
		return err
	}
	name := hex.EncodeToString(owner[:])
	if err := p.verifyCompactRecoveryClosure(ctx, s, prefix, c, owner, floor); err != nil {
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
	return s.catalogStillCurrent(ctx, prefix, c)
}

func (p *S3BlockPublisher) verifyCompactRecoveryClosure(ctx context.Context, s *s3ReadSource, prefix string,
	c committedCatalog, owner v2part.PartID, floor queryCatalog,
) error {
	if r := p.reclaim; r != nil && r.compact != nil && r.compact.prefix == prefix {
		_, err := r.compact.verifyClosure(ctx, c, owner, false, nil, floatVerifyBodies, floor)
		return err
	}
	// A restore-only writer can recover a managed root without operating
	// its reclaimer. It has no endpoint receipt and verifies every body.
	return s.verifyCatalogClosure(ctx, prefix, c, owner, nil)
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
