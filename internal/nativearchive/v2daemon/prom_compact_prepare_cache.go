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
	var image io.Reader
	if w.applied.Through > w.base.Through {
		if w.snapshot != nil {
			image = io.NewSectionReader(w.snapshot.image, 0, w.snapshot.image.Size())
		} else {
			spool, err := w.state.encodeFullCheckpoint(ctx, p.checkpointScope, w.applied.Through, w.manifest, prompart.IntakeCatalogAnchor{})
			if err != nil {
				return err
			}
			defer spool.close()
			image = spool.SectionReader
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
	readers := []io.Reader{bytes.NewReader(header), bytes.NewReader(meta)}
	if image != nil {
		readers = append(readers, image)
	}
	return writeVerifiedCheckpoint(filepath.Join(p.checkpoints, promCompactPreparationName), func(dst io.Writer) error {
		hash := sha256.New()
		if _, err := io.Copy(promCheckpointContextWriter{ctx, io.MultiWriter(dst, hash)}, io.MultiReader(readers...)); err != nil {
			return err
		}
		_, err := dst.Write(hash.Sum(nil))
		return err
	})
}

func (p *PrometheusStore) loadCompactPreparation(ctx context.Context, base prompart.IntakeCheckpointBase) *promCompactPreparation {
	if p.writerCache != nil {
		if w, err := p.readCompactPreparation(ctx, base); err == nil {
			return w
		} else if !errors.Is(err, os.ErrNotExist) && ctx.Err() == nil {
			p.removeCompactPreparation()
		}
	}
	return newCompactPreparation(base)
}

func (p *PrometheusStore) readCompactPreparation(ctx context.Context, base prompart.IntakeCheckpointBase) (*promCompactPreparation, error) {
	file, err := os.Open(filepath.Join(p.checkpoints, promCompactPreparationName))
	if err != nil {
		return nil, err
	}
	keepFile := false
	defer func() {
		if !keepFile {
			file.Close()
		}
	}()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	var header [4]byte
	bodySize := info.Size() - sha256.Size
	if bodySize <= int64(len(header)) || bodySize > int64(len(header))+promCompactProgressLimit+prompart.MaxIntakeCheckpointBaseBytes {
		return nil, errPromCheckpoint
	}
	if _, err := file.ReadAt(header[:], 0); err != nil {
		return nil, err
	}
	size := int64(binary.LittleEndian.Uint32(header[:]))
	if size == 0 || size > min(promCompactProgressLimit, bodySize-int64(len(header))) {
		return nil, errPromCheckpoint
	}
	hash := sha256.New()
	if _, err := io.Copy(promCheckpointContextWriter{ctx, hash}, io.NewSectionReader(file, 0, bodySize)); err != nil {
		return nil, err
	}
	var trailer [sha256.Size]byte
	if _, err := file.ReadAt(trailer[:], bodySize); err != nil {
		return nil, err
	}
	if !bytes.Equal(hash.Sum(nil), trailer[:]) {
		return nil, errPromCheckpoint
	}
	meta := make([]byte, size)
	if _, err := file.ReadAt(meta, int64(len(header))); err != nil {
		return nil, err
	}
	var saved promCompactProgress
	if err := json.Unmarshal(meta, &saved); err != nil ||
		saved.Scope != p.checkpointScope || saved.Owner != p.id || saved.Base != base || saved.Managed != p.archive.compact.managed ||
		saved.Applied.Through < base.Through || saved.Cursor.Through < saved.Applied.Through {
		return nil, errPromCheckpoint
	}
	w := newCompactPreparation(base)
	offset := int64(len(header)) + size
	imageSize := bodySize - offset
	if saved.Applied != w.applied {
		image := &promCheckpointImage{SectionReader: io.NewSectionReader(file, offset, imageSize), file: file}
		full, err := parsePromFullCheckpoint(ctx, image, p.checkpointScope, p.id)
		if err != nil || full.Compact || full.Through != saved.Applied.Through || full.Link != saved.Applied.Digest || full.manifest != saved.Manifest ||
			saved.Applied.Through == base.Through {
			return nil, errPromCheckpoint
		}
		w.applied, w.manifest, w.snapshot = saved.Applied, saved.Manifest, &full
		w.boundary = promCheckpointBoundary{first: saved.Boundary[0], size: saved.Boundary[1], bytes: saved.Boundary[2]}
		w.groups, w.proofs = saved.Groups, saved.Proofs
	} else if imageSize != 0 {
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
	keepFile = w.snapshot != nil
	return w, nil
}

func (p *PrometheusStore) removeCompactPreparation() {
	if p.writerCache != nil {
		_ = os.Remove(filepath.Join(p.checkpoints, promCompactPreparationName))
	}
}
