package v2core

import (
	"context"
	"fmt"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// moveArchive resolves one physical slot at a time using the same clock,
// provenance and version precedence as the native Graphite reader. A closed
// checkpoint owns its range, including the absence of a value in that range.
func moveArchive(ctx context.Context, s *Snapshot, p ApplicationPolicy, id uint64, archive uint32) (map[int64]ArchiveCell, error) {
	grid := p.config.Archives[archive]
	slots := []v2part.SlotRange{{From: 0, Until: grid.Count}}
	winners := make(map[int64]ArchiveCell)
	accept := func(cell ArchiveCell) error {
		slot := cell.Time / grid.Step % grid.Count
		old := winners[slot]
		rank := cell.Compare(old)
		if rank == 0 && cell.Bits != old.Bits {
			return fmt.Errorf("conflicting native versions for %q archive %d slot %d", p.Name, archive, slot)
		}
		if rank > 0 {
			winners[slot] = cell
		}
		return nil
	}
	fence, err := s.ScanMetricRollup(ctx, id, archive, slots, accept)
	if err != nil {
		return nil, err
	}
	_, shard, _ := UnpackID(id)
	for _, part := range s.view.parts {
		scope := part.info.Scope
		if scope.VShard != shard && scope.VShard != v2part.GroupVShard {
			continue
		}
		if err := s.ScanMetricArchive(ctx, scope, id, archive, slots, func(cell ArchiveCell) error {
			if fence != 0 && cell.Time <= fence-grid.Step {
				return nil
			}
			return accept(cell)
		}); err != nil {
			return nil, err
		}
	}
	return winners, nil
}

// Independent producers do not share an order counter. A newer timestamp
// owns a wrapped slot. At the same timestamp the receiver's existing value
// wins, preserving its observable value regardless of the donor's order.
func unionMoveArchive(receiver, donor map[int64]ArchiveCell) {
	for slot, incoming := range donor {
		if incoming.Time > receiver[slot].Time {
			receiver[slot] = incoming
		}
	}
}

func moveEnvelope(ctx context.Context, s *Snapshot, id uint64) ([]byte, int64, error) {
	_, shard, local := UnpackID(id)
	metric := v2part.PackedMetric{VShard: shard, Local: local}
	for _, p := range s.view.parts {
		scope := p.info.Scope
		if scope.VShard != shard && scope.VShard != v2part.GroupVShard {
			continue
		}
		var envelope []byte
		err := p.pin.ScanPackedArchive(ctx, metric, metric, func(row v2part.ArchiveRow) error {
			key, err := v2part.Decode(row.Key)
			if err == nil && key.Archive == v2part.MetadataArchive {
				envelope = append([]byte(nil), row.Value...)
			}
			return err
		})
		if err != nil || envelope != nil {
			return envelope, scope.Partition, err
		}
	}
	return nil, 0, fmt.Errorf("packed ID %d has no policy envelope", id)
}
