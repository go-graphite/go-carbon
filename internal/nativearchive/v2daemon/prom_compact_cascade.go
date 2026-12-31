package v2daemon

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"

	"github.com/go-graphite/go-carbon/internal/prompart"
)

const compactCascadeStage = ".compact-cascade"

func (p *PrometheusStore) compactAdmissionFloor(tenant string) int64 {
	maximum, ok := p.tenantMax[tenant]
	if !ok {
		return math.MinInt64
	}
	floor := max(promSubtract(maximum, promHeadHalfBlockMS), p.promHeadFloor(tenant))
	if p.window > 0 {
		floor = min(floor, promSubtract(maximum, p.window.Milliseconds()))
	}
	return floor
}

// A failed stage keeps new appends and local archive expiry behind the
// transaction until its durable outcome can be read on the next pass.
func (p *PrometheusStore) cascadeCompactArchives(ctx context.Context) (bool, error) {
	c := p.archive.compact
	if c.through.Load() == 0 {
		c.replacing = false
		return false, nil
	}
	c.replacing = true
	work, err := p.reclaim.CompactReplacementWork(ctx)
	if err != nil {
		return false, err
	}
	if !work.Published {
		if len(work.Inputs) < 2 {
			c.replacing = false
			return false, nil
		}
		if err := p.buildCompactReplacement(ctx, work); err != nil {
			var refused prompart.FloatArchiveCompactionRefusal
			if work.Merged.First == 0 && errors.As(err, &refused) {
				c.replacing = false
				return false, nil
			}
			return false, err
		}
		work, err = p.reclaim.CompactReplacementWork(ctx)
		if err != nil || !work.Published {
			return true, errors.Join(err, prompart.ErrS3CatalogCoverage)
		}
	}
	id := work.Merged
	dir := p.archive.identityPath(id)
	if err := p.reclaim.RestoreCompactReplacement(ctx, dir, work); err != nil {
		return true, err
	}
	if err := p.reader.ReplaceFloatArchives(ctx, dir, p.id, id, work.Inputs, p.indexed); err != nil {
		return true, err
	}
	if p.archive.replacementPaths == nil {
		p.archive.replacementPaths = make(map[prompart.FloatGeneration]string)
	}
	p.archive.replacementPaths[prompart.FloatGeneration{First: id.First, Last: id.Last, Archive: true}] = dir
	if p.journalLease.CheckpointFrontier().Base.Catalog == work.Anchor {
		err = p.reclaim.SweepCompactProofs(ctx, p.verifyRemoteRecoveryBase)
	} else if err = p.reclaim.SyncCompactCatalog(ctx); err == nil {
		err = p.publishCompactCheckpoint(ctx)
	}
	c.replacing = err != nil
	return true, err
}

func (p *PrometheusStore) buildCompactReplacement(ctx context.Context, work prompart.CompactReplacementWork) error {
	inputs := make([]prompart.FloatArchiveInput, 0, len(work.Inputs))
	for _, id := range work.Inputs {
		dir, _ := p.expiryPaths(prompart.FloatGeneration{First: id.First, Last: id.Last, Archive: true})
		in, err := prompart.OpenFloatArchiveForMerge(ctx, dir, p.id, id.First, id.Last)
		if err != nil {
			return err
		}
		inputs = append(inputs, in)
	}
	p.accountingMu.RLock()
	plan, err := p.reader.PlanFloatArchiveReplacement(inputs, p.compactAdmissionFloor)
	p.accountingMu.RUnlock()
	if err != nil {
		return err
	}
	stage := filepath.Join(filepath.Dir(p.archive.dir), compactCascadeStage)
	if err := os.RemoveAll(stage); err != nil {
		return err
	}
	if err := os.Mkdir(stage, 0700); err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	return p.reclaim.PublishCompactReplacement(ctx, filepath.Join(stage, "archive"), plan, work.Anchor, func() (func(), error) {
		p.accountingMu.RLock()
		if !p.accountingFailed {
			if unpin, ok := p.reader.PinClosedFloatArchiveSpan(plan, p.compactAdmissionFloor); ok {
				return func() {
					unpin()
					p.accountingMu.RUnlock()
				}, nil
			}
		}
		p.accountingMu.RUnlock()
		return nil, prompart.ErrS3CatalogCoverage
	})
}
