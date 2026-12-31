package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const (
	intakeBaseManifestMagic  = "GCPSFBM1"
	intakeBaseManifestHeader = len(intakeBaseManifestMagic) + 8
	intakeBaseShardBytes     = 16 << 20
)

// IntakeCheckpointBase binds the complete snapshot and the logical link
// digest carried by the first incremental checkpoint after Through.
type IntakeCheckpointBase struct {
	Through    uint64
	Link       v2part.Digest
	Digest     v2part.Digest
	Catalog    IntakeCatalogAnchor
	FirstLoose uint64 `json:",omitempty"` // Zero retains the legacy seal dependency.
	Compact    bool   `json:",omitempty"`
}

func (b IntakeCheckpointBase) Valid() bool {
	if b.Through == 0 || b.Through == ^uint64(0) || b.Link == (v2part.Digest{}) || b.Digest == (v2part.Digest{}) {
		return false
	}
	if b.Compact {
		return b.Catalog.valid(1) && b.Catalog.Through <= b.Through && b.FirstLoose == b.Catalog.Through+1
	}
	return (b.Catalog == (IntakeCatalogAnchor{}) || b.Catalog.valid(b.Through)) &&
		(b.FirstLoose == 0 || b.FirstLoose > 1 && b.FirstLoose-1 <= b.Through && b.Catalog.valid(b.Through))
}

func intakeBaseKey(prefix string, owner v2part.PartID, b IntakeCheckpointBase) string {
	return fmt.Sprintf("prom-intake-checkpoint-base-v1/%s/%x/%020d/%x", prefix, owner, b.Through, b.Digest)
}

func intakeBaseShardKey(key string, index int, digest v2part.Digest) string {
	return fmt.Sprintf("%s/%08d-%x", key, index, digest)
}

func (p *S3BlockPublisher) PutIntakeCheckpointBase(ctx context.Context, prefix string, owner v2part.PartID, b IntakeCheckpointBase, manifest v2part.Digest, raw []byte) error {
	if !b.Valid() || len(raw) == 0 || b.Digest != sha256.Sum256(raw) {
		return ErrS3Corrupt
	}
	if err := p.verifyIntakeCheckpointSeal(ctx, owner, b.Through, manifest); err != nil {
		return err
	}
	return p.putIntakeCheckpointBase(ctx, prefix, owner, b, raw)
}

// PutReboundCompactCheckpointBase publishes a same-P image whose admission
// state and boundary were inherited from the authenticated compact base. A
// compact-covered boundary need not have its original canonical slot.
func (p *S3BlockPublisher) PutReboundCompactCheckpointBase(ctx context.Context, prefix, catalog string, owner v2part.PartID,
	old, next IntakeCheckpointBase, raw []byte,
) error {
	if !old.Compact || !next.Compact || old.Through != next.Through || old.Link != next.Link ||
		!canAdvanceCheckpointBase(old, next, 0) && !sameCompactExpiryBoundary(old, next) {
		return ErrS3CatalogCoverage
	}
	if _, err := p.ReadIntakeCheckpointBase(ctx, prefix, owner, old, 256<<20); err != nil {
		return err
	}
	s := p.catalogReadback()
	current, err := s.committedCatalogMode(ctx, catalog, p.prefix, true)
	if err != nil {
		return err
	}
	if current.anchor(catalog, owner) != next.Catalog {
		return ErrS3CatalogCoverage
	}
	if err := s.verifyCatalogAnchor(ctx, catalog, current, owner, old.Catalog); err != nil {
		return err
	}
	if !next.Valid() || len(raw) == 0 || next.Digest != sha256.Sum256(raw) {
		return ErrS3Corrupt
	}
	return p.putIntakeCheckpointBase(ctx, prefix, owner, next, raw)
}

func (p *S3BlockPublisher) putIntakeCheckpointBase(ctx context.Context, prefix string, owner v2part.PartID, b IntakeCheckpointBase, raw []byte) error {
	key := intakeBaseKey(prefix, owner, b)
	if len(raw) <= intakeBaseShardBytes {
		return p.put(ctx, key, bytes.NewReader(raw), int64(len(raw)), b.Digest)
	}

	// Larger images use fixed-size shards. Publish the immutable manifest
	// only after every shard has a receipt. The owner pins the digest of
	// the reassembled bytes, independent of the object layout.
	index := binary.LittleEndian.AppendUint64([]byte(intakeBaseManifestMagic), uint64(len(raw)))
	for offset := 0; offset < len(raw); offset += intakeBaseShardBytes {
		shard := raw[offset:min(len(raw), offset+intakeBaseShardBytes)]
		digest := sha256.Sum256(shard)
		if err := p.put(ctx, intakeBaseShardKey(key, offset/intakeBaseShardBytes, digest), bytes.NewReader(shard), int64(len(shard)), digest); err != nil {
			return err
		}
		index = append(index, digest[:]...)
	}
	return p.put(ctx, key, bytes.NewReader(index), int64(len(index)), sha256.Sum256(index))
}

func (p *S3BlockPublisher) ReadIntakeCheckpointBase(ctx context.Context, prefix string, owner v2part.PartID, b IntakeCheckpointBase, limit int64) ([]byte, error) {
	if !b.Valid() || limit <= 0 {
		return nil, ErrS3Corrupt
	}
	key := intakeBaseKey(prefix, owner, b)
	// The larger representation allowed at this key is the inline image.
	raw, err := p.readIntakeCheckpoint(ctx, key, min(limit, intakeBaseShardBytes))
	if err != nil {
		return nil, err
	}
	if bytes.HasPrefix(raw, []byte(intakeBaseManifestMagic)) {
		raw, err = p.readIntakeBaseShards(ctx, key, raw, limit)
		if err != nil {
			return nil, err
		}
	}
	if len(raw) == 0 || sha256.Sum256(raw) != b.Digest {
		return nil, fmt.Errorf("%w: full checkpoint digest differs", ErrS3Corrupt)
	}
	return raw, nil
}

func (p *S3BlockPublisher) readIntakeBaseShards(ctx context.Context, key string, index []byte, limit int64) ([]byte, error) {
	if len(index) < intakeBaseManifestHeader {
		return nil, ErrS3Corrupt
	}
	size := binary.LittleEndian.Uint64(index[len(intakeBaseManifestMagic):])
	// Check the authenticated result's allocation limit before any shard
	// reads. Never take object paths directly from a manifest.
	pins := index[intakeBaseManifestHeader:]
	if size <= intakeBaseShardBytes || size > uint64(limit) || size > uint64(int(^uint(0)>>1)) {
		return nil, ErrS3Corrupt
	}
	shards := (size-1)/intakeBaseShardBytes + 1
	if len(pins)%sha256.Size != 0 || shards != uint64(len(pins)/sha256.Size) {
		return nil, ErrS3Corrupt
	}
	raw := make([]byte, 0, int(size))
	for i := range len(pins) / sha256.Size {
		digest := v2part.Digest(pins[i*sha256.Size:])
		want := min(intakeBaseShardBytes, cap(raw)-len(raw))
		shard, err := p.readIntakeCheckpoint(ctx, intakeBaseShardKey(key, i, digest), int64(want))
		if err != nil {
			return nil, err
		}
		if len(shard) != want || sha256.Sum256(shard) != digest {
			return nil, fmt.Errorf("%w: full checkpoint shard %d differs", ErrS3Corrupt, i)
		}
		raw = append(raw, shard...)
	}
	return raw, nil
}
