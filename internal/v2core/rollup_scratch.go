package v2core

import (
	"context"
	"errors"
	"slices"

	"golang.org/x/sync/errgroup"
)

const (
	rollupBatchNames       = 8
	maxRollupWorkers       = 8
	maxRollupScratchCells  = 2 << 20
	maxRetainedRollupCells = 64 << 10
)

var errRollupScratch = errors.New("native rollup policy batch exceeds its scratch cell limit")

func (in *rollupInput) reset(id uint64, policy ApplicationPolicy) {
	in.id, in.policy = id, policy
	n := len(policy.config.Archives)
	in.slots = slices.Grow(in.slots, max(0, n-len(in.slots)))[:n]
	in.source = slices.Grow(in.source, max(0, n-len(in.source)))[:n]
	in.previous = slices.Grow(in.previous, max(0, n-len(in.previous)))[:n]
	for i := range n {
		if in.slots[i] == nil {
			in.slots[i] = make(map[int64]rollupVersion)
		}
		in.source[i] = resetRollupSlice(in.source[i])
		in.previous[i] = resetRollupSlice(in.previous[i])
	}
}

func resetRollupSlice[T any](s []T) []T {
	if cap(s) > maxRetainedRollupCells {
		return nil
	}
	return s[:0]
}

// A fixed set of lanes owns scratch independently of the number of jobs.
// The catalog writer joins the workers before it publishes any file.
func runRollupWorkers(ctx context.Context, workers, jobs int, run func(context.Context, int, int) error) error {
	group, ctx := errgroup.WithContext(ctx)
	lanes := min(workers, jobs)
	for lane := range lanes {
		group.Go(func() error {
			for i := lane; i < jobs; i += lanes {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := run(ctx, lane, i); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return group.Wait()
}
