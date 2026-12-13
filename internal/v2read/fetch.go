package v2read

import (
	"context"
	"fmt"
	"math"

	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// Fetch selects one archive for the entire range, including ranges that cross
// a retention boundary. It returns nil for ranges outside retention.
func (r *Reader) Fetch(ctx context.Context, name string, from, until, now int64) (*Series, error) {
	if err := r.begin(ctx); err != nil {
		return nil, err
	}
	defer r.mu.RUnlock()
	metric, err := r.resolve(name)
	if err != nil {
		return nil, err
	}
	return r.fetchResolved(ctx, name, metric, from, until, now)
}

func (r *Reader) fetchResolved(ctx context.Context, name string, metric Metric, from, until, now int64) (*Series, error) {
	archive, start, end, ok, err := renderBounds(metric.Policy, from, until, now)
	if err != nil || !ok {
		return nil, err
	}
	a := metric.Policy.Archives[archive]
	n := (end - start) / a.Step
	if n > MaxRenderPoints {
		return nil, ErrTooLarge
	}

	// A zero-width query expands to one slot only for a populated archive.
	winners := make([]v2core.ArchiveCell, max(n, 1))
	first := start / a.Step % a.Count
	if first < 0 {
		first += a.Count
	}
	spans, count := slotRanges(first, n, a.Count)
	slots := spans[:count]
	populated := false
	accept := func(cell v2core.ArchiveCell) error {
		populated = true
		i := cell.Time/a.Step%a.Count - first
		if i < 0 {
			i += a.Count
		}
		if i >= int64(len(winners)) {
			return nil
		}
		old := winners[i]
		rank := cell.Compare(old)
		if rank > 0 {
			winners[i] = cell
		} else if rank == 0 && cell.Bits != old.Bits {
			return fmt.Errorf("conflicting versions at slot %d", i)
		}
		return nil
	}

	var fence int64
	if archive > 0 {
		fence, err = r.snapshot.ScanMetricRollup(ctx, metric.ID, uint32(archive), slots, accept)
		if err != nil {
			return nil, fmt.Errorf("rollup %q archive %d: %w", name, archive, err)
		}
	}
	// The checkpoint owns closed windows. Base archive cells still own open
	// windows and retain their ability to replace earlier ring slots.
	closedThrough := fence - a.Step
	base := func(cell v2core.ArchiveCell) error {
		if fence != 0 && cell.Time <= closedThrough {
			return nil
		}
		return accept(cell)
	}
	// A cell older than start cannot win a requested timestamp. Keep newer
	// partitions because a later cell in the ring can hide a requested one.
	// An empty range still probes old cells to decide whether to expand.
	prune := n != 0 || fence != 0
	var firstPartition int64
	if prune {
		earliest := start
		if fence != 0 {
			earliest = closedThrough + 1
			if n != 0 {
				earliest = max(earliest, start)
			}
		}
		firstPartition = v2part.MonthPartition(earliest)
	}
	_, shard, _ := v2core.UnpackID(metric.ID)
	for _, scopes := range [][]v2part.Scope{r.shards[shard], r.shards[v2part.GroupVShard]} {
		for _, scope := range scopes {
			if prune && scope.Partition < firstPartition {
				continue
			}
			if err := r.snapshot.ScanMetricArchive(ctx, scope, metric.ID, uint32(archive), slots, base); err != nil {
				return nil, fmt.Errorf("archive %q grid %d partition %d: %w", name, archive, scope.Partition, err)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("archive %q: %w", name, err)
	}
	if n == 0 && populated {
		n, end = 1, end+a.Step
	}
	values := make([]float64, n)
	for i, winner := range winners[:n] {
		values[i] = math.NaN()
		if winner.Time != 0 && winner.Time == start+int64(i)*a.Step {
			values[i] = math.Float64frombits(winner.Bits)
		}
	}
	return &Series{Metric: metric, From: start, Until: end, Step: a.Step, Values: values}, nil
}
