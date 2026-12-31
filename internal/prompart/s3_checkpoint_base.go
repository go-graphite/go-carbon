package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const (
	intakeBaseManifestMagic  = "GCPSFBM1"
	intakeBaseManifestHeader = len(intakeBaseManifestMagic) + 8
	intakeBaseShardBytes     = 16 << 20

	// The root object holds either an inline image or a bounded shard manifest.
	MaxIntakeCheckpointBaseBytes = int64((intakeBaseShardBytes-intakeBaseManifestHeader)/sha256.Size) * intakeBaseShardBytes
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

func validIntakeBaseImage(b IntakeCheckpointBase, image *io.SectionReader) bool {
	return b.Valid() && image != nil && image.Size() > 0 && image.Size() <= MaxIntakeCheckpointBaseBytes
}

func (p *S3BlockPublisher) PutIntakeCheckpointBase(ctx context.Context, prefix string, owner v2part.PartID, b IntakeCheckpointBase, manifest v2part.Digest, image *io.SectionReader) error {
	if !validIntakeBaseImage(b, image) {
		return ErrS3Corrupt
	}
	if err := p.verifyIntakeCheckpointSeal(ctx, owner, b.Through, manifest); err != nil {
		return err
	}
	return p.putIntakeCheckpointBase(ctx, prefix, owner, b, image)
}

// PutReboundCompactCheckpointBase publishes a same-P image whose admission
// state and boundary were inherited from the authenticated compact base. A
// compact-covered boundary need not have its original canonical slot.
func (p *S3BlockPublisher) PutReboundCompactCheckpointBase(ctx context.Context, prefix, catalog string, owner v2part.PartID,
	old, next IntakeCheckpointBase, image *io.SectionReader,
) error {
	if !old.Compact || !next.Compact || old.Through != next.Through || old.Link != next.Link ||
		!canAdvanceCheckpointBase(old, next, 0) && !sameCompactRootBoundary(old, next) {
		return ErrS3CatalogCoverage
	}
	if err := p.ReadIntakeCheckpointBase(ctx, prefix, owner, old, io.Discard); err != nil {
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
	return p.putIntakeCheckpointBase(ctx, prefix, owner, next, image)
}

func (p *S3BlockPublisher) putIntakeCheckpointBase(ctx context.Context, prefix string, owner v2part.PartID, b IntakeCheckpointBase, image *io.SectionReader) error {
	return walkIntakeBaseObjects(ctx, intakeBaseKey(prefix, owner, b), b, image,
		func(key string, raw []byte, digest v2part.Digest) error {
			return p.put(ctx, key, bytes.NewReader(raw), int64(len(raw)), digest)
		})
}

// Visit the exact immutable object layout, with the root last. Keep one shard
// in memory and validate the logical image before visiting its root.
func walkIntakeBaseObjects(ctx context.Context, key string, b IntakeCheckpointBase, image *io.SectionReader,
	visit func(key string, raw []byte, digest v2part.Digest) error,
) error {
	if !validIntakeBaseImage(b, image) {
		return ErrS3Corrupt
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	size := image.Size()
	shard := make([]byte, min(size, intakeBaseShardBytes))
	if size <= intakeBaseShardBytes {
		if _, err := image.ReadAt(shard, 0); err != nil {
			return err
		}
		if sha256.Sum256(shard) != b.Digest {
			return ErrS3Corrupt
		}
		return visit(key, shard, b.Digest)
	}
	shards := (size-1)/intakeBaseShardBytes + 1
	index := append(make([]byte, 0, intakeBaseManifestHeader+int(shards)*sha256.Size), intakeBaseManifestMagic...)
	index = binary.LittleEndian.AppendUint64(index, uint64(size))
	hash := sha256.New()
	for offset := int64(0); offset < size; offset += intakeBaseShardBytes {
		if err := ctx.Err(); err != nil {
			return err
		}
		shard = shard[:min(size-offset, intakeBaseShardBytes)]
		if _, err := image.ReadAt(shard, offset); err != nil {
			return err
		}
		hash.Write(shard)
		digest := sha256.Sum256(shard)
		if err := visit(intakeBaseShardKey(key, int(offset/intakeBaseShardBytes), digest), shard, digest); err != nil {
			return err
		}
		index = append(index, digest[:]...)
	}
	if v2part.Digest(hash.Sum(nil)) != b.Digest {
		return fmt.Errorf("%w: full checkpoint digest differs", ErrS3Corrupt)
	}
	return visit(key, index, sha256.Sum256(index))
}

// ReadIntakeCheckpointBase streams the image to dst, authenticating each shard
// and the whole image. Callers must discard dst on error.
func (p *S3BlockPublisher) ReadIntakeCheckpointBase(ctx context.Context, prefix string, owner v2part.PartID, b IntakeCheckpointBase, dst io.Writer) error {
	if !b.Valid() {
		return ErrS3Corrupt
	}
	key := intakeBaseKey(prefix, owner, b)
	raw, err := p.readIntakeCheckpoint(ctx, key, intakeBaseShardBytes)
	if err != nil {
		return err
	}
	if !bytes.HasPrefix(raw, []byte(intakeBaseManifestMagic)) {
		if len(raw) == 0 || sha256.Sum256(raw) != b.Digest {
			return fmt.Errorf("%w: full checkpoint digest differs", ErrS3Corrupt)
		}
		_, err := bytes.NewReader(raw).WriteTo(dst)
		return err
	}
	return p.readIntakeBaseShards(ctx, key, raw, b.Digest, dst)
}

func (p *S3BlockPublisher) readIntakeBaseShards(ctx context.Context, key string, index []byte, digest v2part.Digest, dst io.Writer) error {
	if len(index) < intakeBaseManifestHeader {
		return ErrS3Corrupt
	}
	size := binary.LittleEndian.Uint64(index[len(intakeBaseManifestMagic):])
	pins := index[intakeBaseManifestHeader:]
	if size <= intakeBaseShardBytes || size > uint64(MaxIntakeCheckpointBaseBytes) {
		return ErrS3Corrupt
	}
	shards := (size-1)/intakeBaseShardBytes + 1
	if len(pins)%sha256.Size != 0 || shards != uint64(len(pins)/sha256.Size) {
		return ErrS3Corrupt
	}
	hash := sha256.New()
	shard := make([]byte, intakeBaseShardBytes)
	for i := range len(pins) / sha256.Size {
		pin := v2part.Digest(pins[i*sha256.Size:])
		shard = shard[:min(intakeBaseShardBytes, size-uint64(i)*intakeBaseShardBytes)]
		if err := p.readIntakeBaseShard(ctx, intakeBaseShardKey(key, i, pin), shard); err != nil {
			return err
		}
		if sha256.Sum256(shard) != pin {
			return fmt.Errorf("%w: full checkpoint shard %d differs", ErrS3Corrupt, i)
		}
		hash.Write(shard)
		if _, err := bytes.NewReader(shard).WriteTo(dst); err != nil {
			return err
		}
	}
	if v2part.Digest(hash.Sum(nil)) != digest {
		return fmt.Errorf("%w: full checkpoint digest differs", ErrS3Corrupt)
	}
	return nil
}

func (p *S3BlockPublisher) readIntakeBaseShard(ctx context.Context, key string, shard []byte) error {
	body, err := p.source.get(ctx, key, 0, 0, int64(len(shard)))
	if err != nil {
		return err
	}
	_, err = io.ReadFull(body, shard)
	if err == nil {
		var extra [1]byte
		if _, err = io.ReadFull(body, extra[:]); err == nil {
			err = fmt.Errorf("%w: oversized full checkpoint shard %q", ErrS3Corrupt, key)
		} else if errors.Is(err, io.EOF) {
			err = nil
		}
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		err = fmt.Errorf("%w: truncated full checkpoint shard %q", ErrS3Corrupt, key)
	}
	return closeS3Body(body, err)
}
