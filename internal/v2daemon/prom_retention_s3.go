package v2daemon

import (
	"context"
	"errors"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

// Only the package's tests can supply a coordinated root provider. Release
// configuration accepts off and observe without enabling reclamation.
type promRemoteReclaim struct {
	budget      prompart.IntakeStockBudget
	destination *prompart.S3ReadConfig
	seals       bool                          // Enable seal retirement in managed fixtures.
	manual      bool                          // Tests drive catalog publication and sweep at exact cut points.
	guard       prompart.IntakeRetentionGuard // Legacy proof fixtures only.
}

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
	if p.reclaim != nil {
		if err := p.reclaimRemoteProofs(ctx); err != nil && ctx.Err() == nil {
			logger.Warn("reclaim Prometheus S3 proofs", zap.Error(err))
		}
	} else if p.blockPublication.catalog != nil {
		if err := p.publishFullCheckpoint(ctx, ^uint64(0)); err != nil && ctx.Err() == nil && !errors.Is(err, prompart.ErrS3Incomplete) {
			logger.Warn("publish full Prometheus S3 checkpoint", zap.Error(err))
		}
	}
	if p.metrics != nil {
		plan.RecordMetrics(p.metrics.Retention)
	}
	for _, candidate := range plan.Candidates {
		logger.Info("Prometheus S3 retention candidate", zap.String("key", candidate.Key),
			zap.String("kind", candidate.Kind()), zap.Uint64("bytes", candidate.Bytes), zap.String("reason", candidate.Reason))
	}
}

func (p *PrometheusStore) reclaimRemoteProofs(ctx context.Context) error {
	through := ^uint64(0)
	if p.blockPublication.catalog == nil {
		var err error
		through, err = p.reclaim.CatalogThrough(ctx)
		if err != nil {
			return err
		}
	}
	rebaseErr := p.publishFullCheckpoint(ctx, through)
	if rebaseErr == nil && p.blockPublication.catalog != nil {
		rebaseErr = p.retireCatalogSeals(ctx)
	}
	return errors.Join(rebaseErr, p.sweepRemoteProofs(ctx))
}

func (p *PrometheusStore) retireCatalogSeals(ctx context.Context) error {
	outbox := p.blockPublication
	if !outbox.catalog.retireSeals {
		return nil
	}
	outbox.checkpointMu.Lock()
	defer outbox.checkpointMu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	f := p.journalLease.CheckpointFrontier()
	if f.Base.Through == 0 || f.Base.FirstLoose == f.Base.Through+1 {
		return nil
	}
	full, err := p.readFullCheckpoint(ctx, f.Base)
	if err != nil {
		return err
	}
	return outbox.publisher.RetireCatalogSeals(ctx, outbox.catalog.prefix, p.journalLease, f, full.manifest)
}

func (p *PrometheusStore) sweepRemoteProofs(ctx context.Context) error {
	return p.reclaim.Sweep(ctx, func(ctx context.Context, base prompart.IntakeCheckpointBase) (v2part.Digest, error) {
		full, err := p.readFullCheckpoint(ctx, base)
		if err != nil {
			return v2part.Digest{}, err
		}
		outbox := p.blockPublication
		if base.FirstLoose != 0 {
			if err := outbox.publisher.VerifyRetiredCatalogSeals(ctx, outbox.catalog.prefix, p.id, base, full.manifest); err != nil {
				return v2part.Digest{}, err
			}
		}
		if base.FirstLoose != base.Through+1 {
			err = outbox.publisher.VerifySealCommit(ctx, p.id, base.Through, full.manifest)
		}
		return full.manifest, err
	})
}
