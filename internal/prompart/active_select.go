package prompart

import (
	"context"
	"math"
	"slices"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

type activeSealSelection struct {
	groups []activeSelectGroup
	parts  map[v2part.PartID][]activeSelectRow
}

type activeSelectGroup struct {
	key        labels.Labels
	seen       bool
	hasSamples bool
	rows       []storage.Series
}

type activeSelectRow struct {
	ordinal uint32
	group   uint32
}

func (s *activeSealSelection) rowsFor(part *sealedPart) ([]activeSelectRow, bool) {
	if s == nil {
		return nil, false
	}
	rows, ok := s.parts[part.desc.Part]
	return rows, ok
}

func (r *Reader) selectActiveSeals(ctx context.Context, plan selectPlan, accounting *queryAccounting, present map[string]struct{}, group bool, seals []sealedBlock) ([]storage.SeriesSet, error) {
	sets := make([]storage.SeriesSet, 0, len(plan.activeSeals.parts))
	builder := labels.NewScratchBuilder(16)
	plan.gatherActive = group
	plan.activeDropEmpty = present != nil
	for _, block := range seals {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !plan.matchesBlock(block) {
			continue
		}
		part := &block.parts[0]
		plan.activeRows = plan.activeSeals.parts[part.desc.Part]
		if len(plan.activeRows) == 0 {
			continue
		}
		rows, err := r.selectPart(ctx, part, plan, accounting, &builder, nil)
		if err != nil {
			return nil, err
		}
		if present != nil {
			rows = slices.DeleteFunc(rows, func(row storage.Series) bool {
				return len(row.(*historicalSeries).points) == 0
			})
		}
		sets = append(sets, &importedSeriesSet{remaining: rows})
	}
	if present != nil {
		var keyBuf []byte
		for i := range plan.activeSeals.groups {
			g := &plan.activeSeals.groups[i]
			if g.hasSamples {
				keyBuf = g.key.Bytes(keyBuf)
				present[string(keyBuf)] = struct{}{}
			}
		}
	}
	if group {
		rows, exact, err := plan.activeSeals.merge(ctx)
		if err != nil {
			return nil, err
		}
		if exact {
			return []storage.SeriesSet{&importedSeriesSet{remaining: rows}}, nil
		}
	}
	return sets, ctx.Err()
}

func (g *activeSelectGroup) account(chunks int64, accounting *queryAccounting) error {
	if !g.seen {
		if err := accounting.addSeries(g.key); err != nil {
			return err
		}
		g.seen = true
	}
	return accounting.addChunks(chunks)
}

func (s *activeSealSelection) merge(ctx context.Context) ([]storage.Series, bool, error) {
	out := make([]storage.Series, 0, len(s.groups))
	for i := range s.groups {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		g := &s.groups[i]
		switch len(g.rows) {
		case 0:
			continue
		case 1:
			out = append(out, g.rows[0])
			continue
		}

		ordered, size := true, 0
		var last int64
		for _, source := range g.rows {
			points := source.(*historicalSeries).points
			if len(points) != 0 {
				ordered = ordered && (size == 0 || last < points[0].Timestamp)
				last = points[len(points)-1].Timestamp
				size += len(points)
			}
		}
		var points []sample
		if ordered {
			if size != 0 {
				points = make([]sample, 0, size)
			}
			for _, source := range g.rows {
				run := source.(*historicalSeries).points
				if len(run) != 0 {
					points = append(points, withoutCounterResetHint(run[0]))
					points = append(points, run[1:]...)
				}
			}
		} else {
			// Ordinary nonzero floats converge to the same maximum for
			// every tie. For other types the legacy label heap can affect
			// precedence, including via an earlier unrelated label group.
			for _, source := range g.rows {
				for _, point := range source.(*historicalSeries).points {
					if point.Histogram != nil || point.StartTimestamp != 0 || point.Value == 0 || math.IsNaN(point.Value) {
						return nil, false, nil
					}
				}
			}
			var err error
			points, err = appendHistoricalSamples(ctx, nil, g.rows, nil)
			if err != nil {
				return nil, false, err
			}
		}
		out = append(out, &historicalSeries{labels: g.key, points: points})
	}
	slices.SortFunc(out, func(a, b storage.Series) int { return labels.Compare(a.Labels(), b.Labels()) })
	return out, true, nil
}
