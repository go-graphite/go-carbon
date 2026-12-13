package v2core

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// RollupCell is a closed coarse archive slot under the packed catalog policy.
type RollupCell struct {
	ID      uint64
	Archive uint32
	sealrollup.Sample
}

// ScanRollups reads the last complete rollup checkpoint in this snapshot and
// returns its exclusive time fence. Zero means no complete checkpoint. The
// underlying archive rows, including open windows, are read through Scan.
func (s *Snapshot) ScanRollups(ctx context.Context, visit func(RollupCell) error) (int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.owner == nil {
		return 0, os.ErrClosed
	}
	if visit == nil {
		return 0, errors.New("rollup scan requires a cell visitor")
	}
	state := s.view.meta.Rollups
	if state == nil || state.Current == nil {
		return 0, nil
	}
	for _, chunk := range s.view.rollups.current {
		if err := scanRollupChunk(ctx, s.owner.root, s.view.packed, chunk, state.Current.Through, visit); err != nil {
			return 0, err
		}
	}
	return state.Current.Through, ctx.Err()
}

func scanRollupChunk(ctx context.Context, root *os.Root, packed *packedCatalog, chunk rollupChunk, through int64, visit func(RollupCell) error) error {
	_, err := v2part.ScanDense(ctx, root, chunk.file().path(), chunk.desc, v2part.ReadAuto, func(row v2part.Row) error {
		k, err := v2part.Decode(row.Key)
		if err != nil {
			return err
		}
		id := packID(packedGroup, k.VShard, k.Local)
		policy, err := packed.keyPolicy(k)
		if err != nil {
			return err
		}
		if k.Archive == 0 || k.Archive == v2part.MetadataArchive || id > chunk.cursor {
			return errors.New("invalid native rollup cell key")
		}
		point, order, correction, err := rollupSample(k, policy, row.Value)
		if err != nil {
			return err
		}
		if correction || order != 1 || point.Time > through-policy.config.Archives[k.Archive].Step {
			return errors.New("invalid native closed rollup cell")
		}
		return visit(RollupCell{ID: id, Archive: k.Archive, Sample: point})
	})
	return err
}

func rollupSample(k v2part.Key, policy ApplicationPolicy, value []byte) (sealrollup.Sample, uint64, bool, error) {
	if uint64(k.Archive) >= uint64(len(policy.config.Archives)) {
		return sealrollup.Sample{}, 0, false, errors.New("unknown native rollup archive")
	}
	p, order, correction, err := sealrollup.ReadRecord(value)
	if err != nil {
		return p, 0, false, err
	}
	a := policy.config.Archives[k.Archive]
	if p.Time%a.Step != 0 || p.Time/a.Step%a.Count != k.BlockStart ||
		v2part.MonthPartition(p.Time) != k.Partition {
		return p, 0, false, errors.New("native rollup sample does not fit its archive key")
	}
	return p, order, correction, nil
}

type rollupInput struct {
	id       uint64
	policy   ApplicationPolicy
	slots    []map[int64]rollupVersion
	source   [][]sealrollup.Sample
	previous [][]sealrollup.Sample
}

type rollupVersion struct {
	sealrollup.Sample
	order                uint64
	replayed, correction bool
}

func compareRollupVersion(a, b rollupVersion) int {
	if c := cmp.Compare(a.Time, b.Time); c != 0 {
		return c
	}
	aIntake := a.replayed && graphiteCorrection(a.order, a.correction)
	bIntake := b.replayed && graphiteCorrection(b.order, b.correction)
	if aIntake != bIntake {
		if aIntake {
			return 1
		}
		return -1
	}
	if a.replayed != b.replayed {
		if a.replayed {
			return -1
		}
		return 1
	}
	if a.correction != b.correction {
		if a.correction {
			return 1
		}
		return -1
	}
	return cmp.Compare(a.order, b.order)
}

type rollupSources struct {
	shards map[uint16][]*v2part.PinnedPart
	group  []*v2part.PinnedPart
}

func indexRollupSources(parts []part) rollupSources {
	out := rollupSources{shards: make(map[uint16][]*v2part.PinnedPart)}
	for _, p := range parts {
		if shard := p.info.Scope.VShard; shard != v2part.GroupVShard {
			out.shards[shard] = append(out.shards[shard], p.pin)
		} else {
			out.group = append(out.group, p.pin)
		}
	}
	return out
}

func (e *Engine) readRollupInputs(ctx context.Context, sources rollupSources, ids []uint64, scratch []rollupInput) (cells int, err error) {
	var pins []*v2part.PinnedPart
	var lastShard uint16 = v2part.GroupVShard
	byID := make(map[uint64]*rollupInput, len(ids))
	for i, id := range ids {
		input := &scratch[i]
		input.reset(id, e.packed.byID[id])
		if len(input.slots) > 1 {
			byID[id] = input
			_, shard, _ := UnpackID(id)
			if shard != lastShard {
				pins = append(pins, sources.shards[shard]...)
				lastShard = shard
			}
		}
	}
	if len(byID) == 0 {
		return cells, nil
	}
	_, loShard, loID := UnpackID(ids[0])
	_, hiShard, hiID := UnpackID(ids[len(ids)-1])
	lo := v2part.PackedMetric{VShard: loShard, Local: loID}
	hi := v2part.PackedMetric{VShard: hiShard, Local: hiID}
	pins = append(pins, sources.group...)
	for _, p := range pins {
		if err := p.ScanPackedArchive(ctx, lo, hi, func(row v2part.ArchiveRow) error {
			k, err := v2part.Decode(row.Key)
			if err != nil {
				return err
			}
			input := byID[packID(packedGroup, k.VShard, k.Local)]
			if input == nil || k.Archive == v2part.MetadataArchive {
				return nil
			}
			p, order, correction, err := rollupSample(k, input.policy, row.Value)
			if err != nil {
				return fmt.Errorf("rollup input %q: %w", input.policy.Name, err)
			}
			versions := input.slots[k.Archive]
			version := rollupVersion{p, order, row.Replayed, correction}
			old, exists := versions[k.BlockStart]
			if !exists {
				if cells == maxRollupScratchCells {
					return errRollupScratch
				}
				cells++
			} else {
				switch compareRollupVersion(version, old) {
				case -1:
					return nil
				case 0:
					if old.Bits != version.Bits {
						return errors.New("conflicting native rollup input at identical rank")
					}
					return nil
				}
			}
			versions[k.BlockStart] = version
			return nil
		}); err != nil {
			return cells, err
		}
	}
	for _, input := range byID {
		for i, slots := range input.slots {
			for _, winner := range slots {
				input.source[i] = append(input.source[i], winner.Sample)
			}
			if len(slots) > maxRetainedRollupCells {
				input.slots[i] = nil
			} else {
				clear(slots)
			}
		}
	}
	if e.meta.Rollups == nil || e.meta.Rollups.Current == nil {
		return cells, nil
	}
	current := e.rollups.current
	start, _ := slices.BinarySearchFunc(current, ids[0], func(c rollupChunk, id uint64) int {
		return cmp.Compare(c.cursor, id)
	})
	last := ids[len(ids)-1]
	end, _ := slices.BinarySearchFunc(current, last, func(c rollupChunk, id uint64) int {
		return cmp.Compare(c.cursor, id)
	})
	// Include the complete batch whose cursor covers the last requested ID.
	if end < len(current) {
		cursor := current[end].cursor
		for end < len(current) && current[end].cursor == cursor {
			end++
		}
	}
	for _, c := range current[start:end] {
		// Descriptors have already validated these keys.
		first, _ := v2part.Decode(c.desc.FirstKey)
		if packID(packedGroup, first.VShard, first.Local) > last {
			continue
		}
		if err := scanRollupChunk(ctx, e.root, e.packed, c, e.meta.Rollups.Current.Through, func(cell RollupCell) error {
			if input := byID[cell.ID]; input != nil {
				if cells == maxRollupScratchCells {
					return errRollupScratch
				}
				cells++
				input.previous[cell.Archive] = append(input.previous[cell.Archive], cell.Sample)
			}
			return nil
		}); err != nil {
			return cells, err
		}
	}
	return cells, nil
}
