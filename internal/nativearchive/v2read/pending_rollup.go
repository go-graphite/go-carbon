package v2read

import (
	"context"
	"fmt"
	"math"

	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// Recompute buckets affected by committed Graphite intake. Maintenance seals
// the closed ones; a folded intake cell can still change the open bucket.
func (r *Reader) scanPendingRollups(ctx context.Context, snap *v2core.Snapshot, name string, m Metric, archive int, now int64, slots []v2part.SlotRange, visit func(v2core.ArchiveCell) error) error {
	policy := m.Policy
	target, fine := policy.Archives[archive], policy.Archives[0]
	oldest := max(1, now-fine.Step*fine.Count)
	partition := v2part.MonthPartition(oldest)
	_, shard, _ := v2core.UnpackID(m.ID)
	buckets := make(map[int64]bool) // true if known to contain pending intake
	add := func(bucket int64, pending bool) {
		if bucket < 1 || bucket > now {
			return
		}
		slot := bucket / target.Step % target.Count
		for _, span := range slots {
			if slot >= span.From && slot < span.Until {
				buckets[bucket] = pending || buckets[bucket]
				return
			}
		}
	}
	add(now-now%target.Step, false)
	for _, scopes := range [][]v2part.Scope{r.shards[shard], r.shards[v2part.GroupVShard]} {
		for _, scope := range scopes {
			if scope.Partition >= partition {
				if err := snap.VisitIntakeTimes(ctx, scope, m.ID, oldest, func(stamp int64) {
					add(stamp-stamp%target.Step, true)
				}); err != nil {
					return err
				}
			}
		}
	}

	policy.Archives = policy.Archives[:archive+1]
	var workspace sealrollup.Workspace
	budget := int64(MaxRenderPoints)
	for start, affected := range buckets {
		source := make([][]sealrollup.Sample, len(policy.Archives))
		for tier, grid := range policy.Archives[:archive] {
			first := max(start/grid.Step, now/grid.Step-grid.Count)
			n := min((start+target.Step)/grid.Step-first, grid.Count)
			if n <= 0 {
				continue
			}
			budget -= n
			if budget < 0 {
				return fmt.Errorf("pending rollup %q: %w", name, ErrTooLarge)
			}
			samples, corrected, err := r.rollupSource(ctx, snap, name, m, tier, first, n)
			if err != nil {
				return err
			}
			if tier == 0 && !affected && !corrected {
				break
			}
			affected = true
			source[tier] = samples
		}
		if !affected {
			continue
		}
		sealed, err := workspace.Project(policy, now, max(now, start+target.Step), source)
		if err != nil {
			return fmt.Errorf("pending rollup %q: %w", name, err)
		}
		for _, p := range sealed[archive] {
			if p.Time == start {
				if err := visit(v2core.ArchiveCell{Sample: p, Order: math.MaxUint64, Replayed: true, Correction: true}); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (r *Reader) rollupSource(ctx context.Context, snap *v2core.Snapshot, name string, metric Metric, archive int, first, n int64) ([]sealrollup.Sample, bool, error) {
	grid := metric.Policy.Archives[archive]
	start := first * grid.Step
	spans, count := slotRanges(first%grid.Count, n, grid.Count)
	winners := make([]v2core.ArchiveCell, n)
	err := r.scanArchive(ctx, snap, name, metric, archive, start, n, spans[:count], func(cell v2core.ArchiveCell) error {
		slot := (cell.Time/grid.Step - first) % grid.Count
		if slot < 0 {
			slot += grid.Count
		}
		if slot < n && cell.Compare(winners[slot]) > 0 {
			winners[slot] = cell
		}
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	corrected := false
	samples := make([]sealrollup.Sample, 0, n)
	for i, cell := range winners {
		if cell.Time != 0 && cell.Time == start+int64(i)*grid.Step {
			samples = append(samples, cell.Sample)
			corrected = corrected || cell.IntakeCorrection()
		}
	}
	return samples, corrected, nil
}
