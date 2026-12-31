package v2daemon

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/go-graphite/go-carbon/internal/prompart"
)

// PlanCompactSealRetirement inspects the compact catalog and the writer's
// retained seal manifests. The live writable recovery root still depends
// on loose seals, so the writer reports their covered bytes as refused.
func (p *PrometheusStore) PlanCompactSealRetirement(ctx context.Context, previous *prompart.CompactSealRetirementPlan,
	held map[string]struct{},
) (prompart.CompactSealRetirementPlan, error) {
	catalog := p.archive.compact
	if catalog == nil {
		return prompart.CompactSealRetirementPlan{}, errors.New("Prometheus compact catalog is disabled")
	}
	outbox := p.blockPublication
	opts := prompart.CompactSealRetirementOptions{
		ArchivePath: func(last uint64) string { return filepath.Join(p.archive.dir, promSequence("archive", last)) },
		SealPath:    func(last uint64) string { return filepath.Join(p.parts, promSequence("seal", last)) },
		Previous:    previous,
		Held:        held,
	}
	if outbox.catalog != nil {
		opts.HoldCatalog = outbox.catalog.prefix
	}
	plan, err := outbox.publisher.PlanCompactSealRetirement(ctx, catalog.prefix, p.id, opts)
	if p.metrics != nil {
		p.metrics.SetCompactSealRetirementBytes(plan.CoveredBytes, plan.RefusedBytes, plan.EligibleBytes)
	}
	return plan, err
}
