package v2daemon

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prompart"
)

const (
	promCompactPreparationName = "compact-preparation-v1"
	promCompactProgressLimit   = 64 << 20
)

// This is an advisory writer cache, separate from the owner-pinned full
// checkpoint. The checksum covers the cursors, proof references and complete
// applied image together. The owner, scope, base and both checkpoint digests
// must match or join the live chain before the image can be used.
type promCompactProgress struct {
	Owner                v2part.PartID
	Scope                v2part.Digest
	Managed              bool
	Base                 prompart.IntakeCheckpointBase
	Applied, Tip, Cursor promCheckpointCursor
	Manifest             v2part.Digest
	Boundary             [3]uint64
	Known                map[uint64]promCheckpointStep
	Groups               []prompart.IntakeRetiredGroup
	Proofs               []prompart.IntakeRetiredLink
}

func (p *PrometheusStore) saveCompactPreparation(ctx context.Context, w *promCompactPreparation) error {
	var image []byte
	if w.applied.Through > w.base.Through {
		if w.snapshot != nil {
			image = w.snapshot.raw
		} else {
			var err error
			image, err = w.state.encodeFullCheckpoint(ctx, p.checkpointScope, w.applied.Through, w.manifest, prompart.IntakeCatalogAnchor{})
			if err != nil {
				return err
			}
		}
	}
	meta, err := json.Marshal(promCompactProgress{
		Owner: p.id, Scope: p.checkpointScope, Managed: p.archive.compact.managed,
		Base: w.base, Applied: w.applied, Tip: w.tip, Cursor: w.cursor, Manifest: w.manifest,
		Boundary: [3]uint64{w.boundary.first, w.boundary.size, w.boundary.bytes},
		Known:    w.known, Groups: w.groups, Proofs: w.proofs,
	})
	if err != nil || len(meta) > promCompactProgressLimit {
		return errors.Join(err, errPromCheckpoint)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	header := binary.LittleEndian.AppendUint32(nil, uint32(len(meta)))
	hash := sha256.New()
	for _, raw := range [][]byte{header, meta, image} {
		_, _ = hash.Write(raw)
	}
	return installVerifiedCheckpoint(filepath.Join(p.checkpoints, promCompactPreparationName), header, meta, image, hash.Sum(nil))
}

func (p *PrometheusStore) loadCompactPreparation(base prompart.IntakeCheckpointBase) *promCompactPreparation {
	if p.writerCache != nil {
		if w, err := p.readCompactPreparation(base); err == nil {
			return w
		} else if !errors.Is(err, os.ErrNotExist) {
			p.removeCompactPreparation()
		}
	}
	return newCompactPreparation(base)
}

func (p *PrometheusStore) readCompactPreparation(base prompart.IntakeCheckpointBase) (*promCompactPreparation, error) {
	file, err := os.Open(filepath.Join(p.checkpoints, promCompactPreparationName))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	const header = 4
	if info.Size() <= header+sha256.Size || info.Size() > header+promCompactProgressLimit+promFullCheckpointLimit+sha256.Size {
		return nil, errPromCheckpoint
	}
	raw := make([]byte, info.Size())
	if _, err := io.ReadFull(file, raw); err != nil {
		return nil, err
	}
	body := raw[:len(raw)-sha256.Size]
	sum := sha256.Sum256(body)
	size := int(binary.LittleEndian.Uint32(body))
	if !bytes.Equal(sum[:], raw[len(body):]) || size <= 0 || size > min(promCompactProgressLimit, len(body)-header) {
		return nil, errPromCheckpoint
	}
	var saved promCompactProgress
	if err := json.Unmarshal(body[header:header+size], &saved); err != nil ||
		saved.Scope != p.checkpointScope || saved.Owner != p.id || saved.Base != base || saved.Managed != p.archive.compact.managed ||
		saved.Applied.Through < base.Through || saved.Cursor.Through < saved.Applied.Through {
		return nil, errPromCheckpoint
	}
	w := newCompactPreparation(base)
	image := body[header+size:]
	if saved.Applied != w.applied {
		full, err := parsePromFullCheckpoint(image, p.checkpointScope, p.id)
		if err != nil || full.Compact || full.Through != saved.Applied.Through || full.Link != saved.Applied.Digest || full.manifest != saved.Manifest ||
			saved.Applied.Through == base.Through {
			return nil, errPromCheckpoint
		}
		w.applied, w.manifest, w.snapshot = saved.Applied, saved.Manifest, &full
		w.boundary = promCheckpointBoundary{saved.Boundary[0], saved.Boundary[1], saved.Boundary[2]}
		w.groups, w.proofs = saved.Groups, saved.Proofs
	} else if len(image) != 0 {
		return nil, errPromCheckpoint
	}
	// Reconstruct the path to the saved backward cursor from local
	// references. A new owner tip must walk down to this progress before
	// applying any more deltas.
	for at := saved.Tip; at != saved.Cursor; {
		step := saved.Known[at.Through]
		if !step.joins(at, saved.Cursor.Through) {
			return nil, errPromCheckpoint
		}
		w.pending = append(w.pending, at.Through)
		at = step.Before
	}
	w.tip, w.cursor = saved.Tip, saved.Cursor
	if saved.Known != nil {
		w.known = saved.Known
	}
	return w, nil
}

func (p *PrometheusStore) removeCompactPreparation() {
	if p.writerCache != nil {
		_ = os.Remove(filepath.Join(p.checkpoints, promCompactPreparationName))
	}
}
