package prompart

import (
	"context"
	"fmt"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
)

type selectPlan struct {
	tenant     string
	window     sourceWindow
	matchers   []*labels.Matcher
	labelsOnly bool
}

func planSelect(ctx context.Context, req prom.SelectRequest) (selectPlan, error) {
	if err := ctx.Err(); err != nil {
		return selectPlan{}, err
	}
	matchers, err := req.CompileMatchers()
	if err != nil {
		return selectPlan{}, err
	}
	if err := validateSelect(req.Tenant, req.Start, req.End, matchers); err != nil {
		return selectPlan{}, fmt.Errorf("%w: %v", prom.ErrInvalidSelect, err)
	}
	return selectPlan{req.Tenant, sourceWindow{req.Start, req.End}, matchers, req.LabelsOnly}, nil
}

func (p selectPlan) matchesBlock(b sealedBlock) bool {
	m := b.manifest
	return m.Tenant == p.tenant && m.SourceBounds.MinTime <= p.window.end && m.SourceBounds.MaxTime > p.window.start
}
