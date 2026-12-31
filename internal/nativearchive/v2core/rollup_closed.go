package v2core

import (
	"context"

	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
)

type plannedRollupCell struct {
	RollupCell
	slot int64
}

func planClosedRollups(ctx context.Context, through int64, inputs []rollupInput, workspaces []sealrollup.Workspace, stats *rollupWorkerStats) ([][]plannedRollupCell, error) {
	out := make([][]plannedRollupCell, len(inputs))
	err := runRollupWorkers(ctx, len(workspaces), len(inputs), stats, func(_ context.Context, lane, i int) error {
		in := &inputs[i]
		config := in.policy.config
		if len(config.Archives) < 2 {
			return nil
		}
		sealed, err := workspaces[lane].Seal(config, through, in.source, in.previous)
		if err != nil {
			return err
		}
		for archive := 1; archive < len(sealed); archive++ {
			a := config.Archives[archive]
			for _, point := range sealed[archive] {
				out[i] = append(out[i], plannedRollupCell{
					RollupCell: RollupCell{ID: in.id, Archive: uint32(archive), Sample: point},
					slot:       point.Time / a.Step % a.Count,
				})
			}
		}
		return nil
	})
	return out, err
}
