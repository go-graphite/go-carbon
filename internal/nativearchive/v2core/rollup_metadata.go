package v2core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

var rollupPrefix = []byte{255, 'V', '2', 'R', 0}
var rollupLimit = []byte{255, 'V', '2', 'R', 1}
var rollupDir = filepath.Join(firstOwner, "rollups")

type rollupCheckpoint struct {
	Through int64
	Input   v2part.Digest
	Cursor  uint64
	Chunks  int
}

type rollupState struct {
	Current  *rollupCheckpoint `json:",omitempty"`
	Building *rollupCheckpoint `json:",omitempty"`
}

type rollupChunk struct {
	desc   v2part.Descriptor
	cursor uint64
	index  uint32
}

type rollupView struct {
	current, building []rollupChunk
}

func (c rollupCheckpoint) generation() v2part.Digest {
	id := binary.BigEndian.AppendUint64(c.Input[:], uint64(c.Through))
	return sha256.Sum256(id)
}

func (c rollupCheckpoint) sameInput(other rollupCheckpoint) bool {
	return c.Through == other.Through && c.Input == other.Input
}

func (c rollupCheckpoint) prefix() []byte {
	gen := c.generation()
	return append(bytes.Clone(rollupPrefix), gen[:]...)
}

func (c rollupCheckpoint) valid(packed *packedCatalog) bool {
	_, assigned := packed.byID[c.Cursor]
	return assigned && c.Through > 0 && c.Through <= math.MaxUint32 &&
		c.Input != (v2part.Digest{}) && c.Chunks >= 0 && c.Chunks <= maxParts
}

func (c rollupChunk) key(checkpoint rollupCheckpoint) []byte {
	key := binary.BigEndian.AppendUint64(checkpoint.prefix(), c.cursor)
	return binary.BigEndian.AppendUint32(key, c.index)
}

func (c rollupChunk) write(batch *pebble.Batch, checkpoint rollupCheckpoint) error {
	raw, err := c.desc.MarshalBinary()
	if err != nil {
		return err
	}
	return batch.Set(c.key(checkpoint), raw, nil)
}

func (c rollupChunk) file() retiredFile {
	return retiredFile{retiredRollup, partDigest(c.desc.SHA256)}
}

func rollupPartID(gen v2part.Digest, cursor uint64, index uint32) v2part.PartID {
	key := binary.BigEndian.AppendUint64(gen[:], cursor)
	sum := sha256.Sum256(binary.BigEndian.AppendUint32(key, index))
	return v2part.PartID(sum[:16])
}

func (e *Engine) loadRollups(ctx context.Context, db *pebble.DB) (err error) {
	state := e.meta.Rollups
	if state == nil || state.Current == nil && state.Building == nil {
		return errors.New("missing native rollup checkpoint metadata")
	}
	if state.Current != nil && !state.Current.valid(e.packed) ||
		state.Building != nil && !state.Building.valid(e.packed) {
		return errors.New("invalid native rollup checkpoint metadata")
	}
	var last uint64
	for id := range e.packed.byID {
		last = max(last, id)
	}
	if state.Current != nil && state.Current.Cursor != last ||
		state.Building != nil && (state.Building.Cursor >= last ||
			state.Current != nil && (state.Building.Through < state.Current.Through || state.Building.sameInput(*state.Current))) {
		return errors.New("invalid native rollup cursor")
	}
	info, err := e.root.Lstat(rollupDir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return errors.New("native rollups path must be a directory")
	}
	it, err := db.NewIter(&pebble.IterOptions{LowerBound: rollupPrefix, UpperBound: rollupLimit})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	for valid := it.First(); valid; valid = it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := it.Key()
		var checkpoint *rollupCheckpoint
		var chunks *[]rollupChunk
		switch {
		case state.Current != nil && bytes.HasPrefix(key, state.Current.prefix()):
			checkpoint, chunks = state.Current, &e.rollups.current
		case state.Building != nil && bytes.HasPrefix(key, state.Building.prefix()):
			checkpoint, chunks = state.Building, &e.rollups.building
		default:
			return errors.New("native rollup chunk has no checkpoint")
		}
		tail := key[len(rollupPrefix)+sha256.Size:]
		if len(tail) != 12 || len(*chunks) >= checkpoint.Chunks {
			return errors.New("invalid native rollup chunk binding")
		}
		c := rollupChunk{cursor: binary.BigEndian.Uint64(tail), index: binary.BigEndian.Uint32(tail[8:])}
		raw, err := it.ValueAndErr()
		if err != nil {
			return err
		}
		c.desc, err = v2part.ParseDescriptor(raw)
		if err != nil {
			return err
		}
		_, assigned := e.packed.byID[c.cursor]
		if !assigned || c.cursor > checkpoint.Cursor || c.desc.Encoding != v2part.DenseEncoding ||
			c.desc.Scope.Part != rollupPartID(checkpoint.generation(), c.cursor, c.index) ||
			c.desc.Coverage.MinTime <= 0 || c.desc.Coverage.MaxTime >= checkpoint.Through ||
			v2part.MonthPartition(c.desc.Coverage.MinTime) != c.desc.Scope.Partition ||
			v2part.MonthPartition(c.desc.Coverage.MaxTime) != c.desc.Scope.Partition {
			return errors.New("invalid native rollup chunk descriptor")
		}
		if err := e.packed.checkDescriptor(c.desc); err != nil {
			return err
		}
		path := c.file().path()
		if _, exists := e.files[path]; exists || e.retired[c.file()] != 0 {
			return errors.New("duplicate or retired native rollup chunk")
		}
		pin, err := v2part.Pin(ctx, e.root, path, c.desc)
		if err != nil {
			return fmt.Errorf("verify native rollup chunk %s: %w", path, err)
		}
		if e.rollupPins != nil && checkpoint == state.Current {
			e.rollupPins[path] = pin
		} else if err := pin.Close(); err != nil {
			return err
		}
		e.files[path] = struct{}{}
		*chunks = append(*chunks, c)
	}
	if state.Current != nil && len(e.rollups.current) != state.Current.Chunks ||
		state.Building != nil && len(e.rollups.building) != state.Building.Chunks {
		return errors.New("missing native rollup chunk bindings")
	}
	return it.Error()
}

func (v *ownerView) copyRollups(ctx context.Context, stage string, source *os.Root) error {
	dir := filepath.Join(stage, "rollups")
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	for _, chunks := range [][]rollupChunk{v.rollups.current, v.rollups.building} {
		for _, chunk := range chunks {
			pin, err := v2part.Pin(ctx, source, chunk.file().path(), chunk.desc)
			if err != nil {
				return err
			}
			if err := errors.Join(copyPart(ctx, dir, part{pin: pin}), pin.Close()); err != nil {
				return err
			}
		}
	}
	return syncDirectory(dir)
}

func (v *ownerView) writeRollups(batch *pebble.Batch) error {
	if v.meta.Rollups == nil {
		return nil
	}
	for _, c := range v.rollups.current {
		if err := c.write(batch, *v.meta.Rollups.Current); err != nil {
			return err
		}
	}
	for _, c := range v.rollups.building {
		if err := c.write(batch, *v.meta.Rollups.Building); err != nil {
			return err
		}
	}
	return nil
}
