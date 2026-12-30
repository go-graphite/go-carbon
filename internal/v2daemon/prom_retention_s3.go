package v2daemon

import (
	"context"
	"time"

	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

// The observer shares the publication worker's lifetime. Its scans run
// independently so inventory work cannot hold up publication or intake.
func (p *PrometheusStore) startRemoteRetention() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	stopPublication := p.blockPublication.stop
	p.blockPublication.stop = func() {
		cancel()
		<-done
		stopPublication()
	}
	go func() {
		defer close(done)
		ticker := time.NewTicker(15 * time.Minute)
		defer ticker.Stop()
		for {
			if ctx.Err() != nil {
				return
			}
			p.observeRemoteRetention(ctx)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

func (p *PrometheusStore) observeRemoteRetention(ctx context.Context) {
	start := time.Now()
	plan, err := p.journalLease.PlanRetention()
	if p.metrics != nil {
		p.metrics.Retention.ObserveScan(start, err)
	}
	logger := zapwriter.Logger("prometheus")
	if err != nil {
		logger.Warn("observe Prometheus S3 retention", zap.Error(err))
		return
	}
	if err := p.publishFullCheckpoint(ctx, plan.Catalog); err != nil && ctx.Err() == nil {
		logger.Warn("publish full Prometheus S3 checkpoint", zap.Error(err))
	}
	if p.metrics != nil {
		plan.RecordMetrics(p.metrics.Retention)
	}
	for _, candidate := range plan.Candidates {
		logger.Info("Prometheus S3 retention candidate", zap.String("key", candidate.Key),
			zap.String("kind", candidate.Kind()), zap.Uint64("bytes", candidate.Bytes), zap.String("reason", candidate.Reason))
	}
}
