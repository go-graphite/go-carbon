package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/klauspost/compress/zstd"
)

const (
	intakeIncrementMagic      = "GCPSINC2"
	intakeIncrementAnchorSize = 8 + sha256.Size + len(v2part.PartID{})
	intakeIncrementHeader     = len(intakeIncrementMagic) + sha256.Size + len(v2part.PartID{}) +
		8 + intakeIncrementAnchorSize + 4
)

// IntakeCheckpointIncrement pins the newest incremental object in a
// checkpoint chain. A legacy suffix can extend the chain without moving it.
type IntakeCheckpointIncrement struct {
	Through uint64
	Digest  v2part.Digest
	Epoch   v2part.PartID
}

func (a IntakeCheckpointIncrement) valid(frontier uint64) bool {
	if a.Through == 0 {
		return a == (IntakeCheckpointIncrement{})
	}
	return a.Through > 1 && a.Through <= frontier &&
		a.Digest != (v2part.Digest{}) && a.Epoch != (v2part.PartID{})
}

func intakeIncrementKey(prefix string, owner v2part.PartID, anchor IntakeCheckpointIncrement) string {
	return fmt.Sprintf("prom-intake-checkpoint-v2/%s/%x/%020d/%x", prefix, owner, anchor.Through, anchor.Digest)
}

// IntakeCheckpointCodec encodes G61 per-seal changes for remote storage while
// preserving their original local bytes and logical digest chain. Use one
// codec per publication or restore, in sequence.
type IntakeCheckpointCodec struct {
	encoder *zstd.Encoder
	decoder *zstd.Decoder
}

func (c *IntakeCheckpointCodec) Close() {
	if c.encoder != nil {
		c.encoder.Close()
	}
	if c.decoder != nil {
		c.decoder.Close()
	}
}

// Encode stores the current generation's changes and the previous incremental
// anchor. The owner CAS pins the digest of this entire representation.
func (c *IntakeCheckpointCodec) Encode(scope v2part.Digest, epoch v2part.PartID, last uint64, prior IntakeCheckpointIncrement, raw []byte) (IntakeCheckpointIncrement, []byte, error) {
	header := append([]byte(intakeIncrementMagic), scope[:]...)
	header = append(header, epoch[:]...)
	header = binary.LittleEndian.AppendUint64(header, last)
	header = binary.LittleEndian.AppendUint64(header, prior.Through)
	header = append(header, prior.Digest[:]...)
	header = append(header, prior.Epoch[:]...)
	header = binary.LittleEndian.AppendUint32(header, uint32(len(raw)))
	if c.encoder == nil {
		var err error
		c.encoder, err = zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest))
		if err != nil {
			return IntakeCheckpointIncrement{}, nil, err
		}
	}
	body := c.encoder.EncodeAll(raw, header)
	return IntakeCheckpointIncrement{Through: last, Digest: sha256.Sum256(body), Epoch: epoch}, body, nil
}

func (c *IntakeCheckpointCodec) Decode(scope v2part.Digest, anchor IntakeCheckpointIncrement, body []byte, limit int) (IntakeCheckpointIncrement, []byte, error) {
	var prior IntakeCheckpointIncrement
	if !anchor.valid(anchor.Through) || anchor.Through == 0 ||
		len(body) <= intakeIncrementHeader || len(body) > limit || sha256.Sum256(body) != anchor.Digest {
		return prior, nil, fmt.Errorf("%w: invalid incremental checkpoint digest or size", ErrS3Corrupt)
	}
	scopeAt := len(intakeIncrementMagic)
	epochAt := scopeAt + len(scope)
	lastAt := epochAt + len(anchor.Epoch)
	priorAt := lastAt + 8
	rawSizeAt := priorAt + intakeIncrementAnchorSize
	if string(body[:scopeAt]) != intakeIncrementMagic ||
		!bytes.Equal(body[scopeAt:epochAt], scope[:]) ||
		!bytes.Equal(body[epochAt:lastAt], anchor.Epoch[:]) ||
		binary.LittleEndian.Uint64(body[lastAt:priorAt]) != anchor.Through {
		return prior, nil, fmt.Errorf("%w: incremental checkpoint scope, epoch or sequence mismatch", ErrS3Corrupt)
	}
	prior.Through = binary.LittleEndian.Uint64(body[priorAt:])
	copy(prior.Digest[:], body[priorAt+8:])
	copy(prior.Epoch[:], body[priorAt+8+sha256.Size:])
	rawSize := int(binary.LittleEndian.Uint32(body[rawSizeAt:]))
	if !prior.valid(anchor.Through-1) || rawSize <= 0 || rawSize > limit {
		return prior, nil, fmt.Errorf("%w: invalid incremental checkpoint predecessor or decoded size", ErrS3Corrupt)
	}
	if c.decoder == nil {
		var err error
		c.decoder, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderMaxMemory(uint64(limit)), zstd.WithDecodeAllCapLimit(true))
		if err != nil {
			return prior, nil, err
		}
	}
	raw, err := c.decoder.DecodeAll(body[intakeIncrementHeader:], make([]byte, 0, rawSize))
	if err != nil || len(raw) != rawSize {
		return prior, nil, fmt.Errorf("%w: decode incremental checkpoint (decoded %d of %d bytes): %s", ErrS3Corrupt, len(raw), rawSize, fmt.Sprint(err))
	}
	return prior, raw, nil
}

func (p *S3BlockPublisher) PutIntakeCheckpointIncrement(ctx context.Context, prefix string, owner v2part.PartID, anchor IntakeCheckpointIncrement, manifest v2part.Digest, body []byte) error {
	if err := p.verifyIntakeCheckpointSeal(ctx, owner, anchor.Through, manifest); err != nil {
		return err
	}
	key := intakeIncrementKey(prefix, owner, anchor)
	return p.put(ctx, key, bytes.NewReader(body), int64(len(body)), anchor.Digest)
}

func (p *S3BlockPublisher) ReadIntakeCheckpointIncrement(ctx context.Context, prefix string, owner v2part.PartID, anchor IntakeCheckpointIncrement, limit int64) ([]byte, error) {
	return p.readIntakeCheckpoint(ctx, intakeIncrementKey(prefix, owner, anchor), limit)
}
