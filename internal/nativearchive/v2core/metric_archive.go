package v2core

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// ArchiveCell is a candidate for one physical archive slot. Compare reports
// the same version precedence used when sealing the rollup checkpoint.
type ArchiveCell struct {
	sealrollup.Sample
	Order      uint64
	Replayed   bool
	Correction bool
}

func (c ArchiveCell) Compare(other ArchiveCell) int {
	return compareRollupVersion(
		rollupVersion{c.Sample, c.Order, c.Replayed, c.Correction},
		rollupVersion{other.Sample, other.Order, other.Replayed, other.Correction},
	)
}

// IntakeCorrection reports whether the cell was written by Graphite intake.
func (c ArchiveCell) IntakeCorrection() bool {
	return graphiteCorrection(c.Order, c.Correction)
}

// PackedGroup returns the group admitted by the converter dictionary.
func (s *Snapshot) PackedGroup() (v2part.Group, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.owner == nil {
		return "", os.ErrClosed
	}
	if s.view.packed == nil {
		return "", errors.New("native read requires a packed dictionary")
	}
	return s.view.packed.header.Group, nil
}

// ScanMetricArchive visits one archive of a packed metric in a single scope.
// It merges committed replay rows using the same precedence as Snapshot.Scan.
func (s *Snapshot) ScanMetricArchive(ctx context.Context, scope v2part.Scope, id uint64, archive uint32, slots []v2part.SlotRange, visit func(ArchiveCell) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.owner == nil {
		return os.ErrClosed
	}
	i, ok := s.view.byScope[scope]
	if !ok {
		return os.ErrNotExist
	}
	p, metric, err := s.archivePolicy(id, archive, visit)
	if err != nil {
		return err
	}
	if p.Group != scope.Group || scope.VShard != v2part.GroupVShard && scope.VShard != metric.VShard {
		return errors.New("packed metric outside archive scope")
	}
	rows := s.view.pending[scope]
	var pending map[string][26]byte
	if len(rows) != 0 {
		key, err := partsformat.Encode(v2part.Key{
			Group: scope.Group, VShard: metric.VShard, Local: metric.Local, ByID: true,
			Partition: scope.Partition, Part: scope.Part, Archive: archive,
		})
		if err != nil {
			return err
		}
		prefix := string(key[:len(key)-4]) // all slots of this packed archive
		pending = make(map[string][26]byte)
		for k, value := range rows {
			if !strings.HasPrefix(k, prefix) {
				continue
			}
			slot := int64(binary.BigEndian.Uint32([]byte(k[len(prefix):])))
			for _, span := range slots {
				if slot >= span.From && slot < span.Until {
					pending[k] = value
					break
				}
			}
		}
	}
	for _, runs := range s.view.livePending {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := pendingRunKey{partition: scope.Partition, part: scope.Part, id: id, archive: archive}
		samples := findPendingRun(runs, key)
		if len(samples) == 0 {
			continue
		}
		if pending == nil {
			pending = make(map[string][26]byte)
		}
		if err := selectPendingSlots(pending, scope, key, samples, slots); err != nil {
			return err
		}
	}
	pin := s.view.parts[i].pin
	return mergeArchiveRows(ctx, func(ctx context.Context, emit func(v2part.ArchiveRow) error) error {
		for _, span := range slots {
			if err := pin.ScanPackedMetricArchive(ctx, metric, archive, span, emit); err != nil {
				return err
			}
		}
		return nil
	}, pending, func(row v2part.ArchiveRow) error {
		return visitArchiveCell(p, row, visit)
	})
}

// ScanMetricRollup visits one coarse archive in the completed checkpoint,
// returning its exclusive fence. In-progress checkpoints are invisible.
func (s *Snapshot) ScanMetricRollup(ctx context.Context, id uint64, archive uint32, slots []v2part.SlotRange, visit func(ArchiveCell) error) (int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.owner == nil {
		return 0, os.ErrClosed
	}
	p, metric, err := s.archivePolicy(id, archive, visit)
	if err != nil {
		return 0, err
	}
	state := s.view.meta.Rollups
	if archive == 0 || state == nil || state.Current == nil {
		return 0, nil
	}
	fence := state.Current.Through
	for _, c := range s.view.rollups.current {
		if id > c.cursor || c.desc.Scope.VShard != v2part.GroupVShard && c.desc.Scope.VShard != metric.VShard {
			continue
		}
		first, err := v2part.Decode(c.desc.FirstKey)
		if err != nil {
			return 0, err
		}
		if packID(first.VShard, first.Local) > id {
			continue
		}
		if err := s.scanMetricRollupChunk(ctx, c, metric, archive, slots, func(row v2part.ArchiveRow) error {
			return visitArchiveCell(p, row, func(cell ArchiveCell) error {
				if cell.Correction || cell.Replayed || cell.Order != 1 || cell.Time > fence-p.config.Archives[archive].Step {
					return errors.New("invalid native closed rollup cell")
				}
				return visit(cell)
			})
		}); err != nil {
			return 0, err
		}
	}
	return fence, ctx.Err()
}

func (s *Snapshot) scanMetricRollupChunk(ctx context.Context, c rollupChunk, metric v2part.PackedMetric, archive uint32, slots []v2part.SlotRange, visit func(v2part.ArchiveRow) error) (err error) {
	path := c.file().path()
	pin := s.owner.rollupPins[path]
	if pin == nil {
		// Maintenance snapshots can see chunks published after open.
		pin, err = v2part.Pin(ctx, s.owner.root, path, c.desc)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, pin.Close()) }()
	}
	for _, span := range slots {
		if err := pin.ScanPackedMetricArchive(ctx, metric, archive, span, visit); err != nil {
			return err
		}
	}
	return nil
}

func (s *Snapshot) archivePolicy(id uint64, archive uint32, visit func(ArchiveCell) error) (ApplicationPolicy, v2part.PackedMetric, error) {
	if s.view.packed == nil || visit == nil {
		return ApplicationPolicy{}, v2part.PackedMetric{}, errors.New("packed archive scan requires a policy and visitor")
	}
	p, ok := s.view.packed.byID[id]
	if !ok || uint64(archive) >= uint64(len(p.config.Archives)) {
		return ApplicationPolicy{}, v2part.PackedMetric{}, fmt.Errorf("unknown packed metric archive %d/%d", id, archive)
	}
	_, shard, local := UnpackID(id)
	return p, v2part.PackedMetric{VShard: shard, Local: local}, nil
}

func visitArchiveCell(p ApplicationPolicy, row v2part.ArchiveRow, visit func(ArchiveCell) error) error {
	key, err := v2part.Decode(row.Key)
	if err != nil {
		return err
	}
	point, order, correction, err := rollupSample(key, p, row.Value)
	if err != nil {
		return err
	}
	return visit(ArchiveCell{Sample: point, Order: order, Replayed: row.Replayed, Correction: correction})
}
