package v2daemon

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

// Fixtures can enroll disposable scopes and step the scheduler manually.
type promRemoteReclaim struct {
	budget       prompart.IntakeStockBudget
	destination  *prompart.S3ReadConfig
	seals        bool                          // Enable seal retirement in managed fixtures.
	expiryWindow time.Duration                 // Compact expiry is enrolled only by private fixtures.
	manual       bool                          // Tests drive catalog publication and sweep at exact cut points.
	guard        prompart.IntakeRetentionGuard // Legacy proof fixtures only.
}

func (p *PrometheusStore) openManagedCompactRetention(ctx context.Context, cfg PrometheusConfig) (err error) {
	ctx, finish := p.keepJournalLease(ctx)
	defer func() { err = errors.Join(err, finish()) }()
	p.reclaim, err = p.journalLease.OpenCompactIntakeReclaim(ctx, p.blockPublication.publisher,
		cfg.CompactCatalogPrefix, p.checkpointPrefix, p.checkpointScope, *cfg.CompactStock, *cfg.CompactMirror, p.checkpoints)
	if err != nil {
		return fmt.Errorf("enable Prometheus managed compact retention: %w", err)
	}
	// The separate plan namespace also sweeps obsolete root documents
	// when compact generation expiry is disabled.
	p.catalogExpiry, err = p.reclaim.EnableCompactCatalogExpiry(ctx)
	if err != nil {
		return fmt.Errorf("open Prometheus compact catalog maintenance: %w", err)
	}
	p.remoteRetentionWindow = cfg.CompactExpiryWindow
	p.copyCompact = true
	return nil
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
		interval := 15 * time.Minute
		if p.remoteRetentionWindow > 0 {
			interval = time.Minute
		}
		ticker := time.NewTicker(interval)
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
	} else if p.blockPublication.catalog != nil && p.archive.compact == nil {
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
	if p.remoteRetentionWindow > 0 && p.archive.compact == nil {
		if err := p.expireRemoteCatalog(ctx); err != nil && ctx.Err() == nil && !errors.Is(err, prompart.ErrS3Incomplete) {
			logger.Warn("expire Prometheus S3 catalog generations", zap.Error(err))
		}
	}
}

func (p *PrometheusStore) expireRemoteCatalog(ctx context.Context) error {
	outbox := p.blockPublication
	publisher, prefix := outbox.publisher, outbox.catalog.prefix
	if p.journalLease.CheckpointFrontier().Base.Through == 0 {
		return nil
	}
	var reanchorErr error
	if p.catalogExpiry != nil {
		reanchorErr = publisher.ReanchorExpiredCatalog(ctx, p.catalogExpiry, p.verifyRemoteRecoveryBase)
	}
	plan, planErr := publisher.PlanCatalogExpiry(ctx, prefix, p.journalLease, p.remoteRetentionWindow)
	if planErr == nil {
		var bytes uint64
		logger := zapwriter.Logger("prometheus")
		for _, candidate := range plan.Generations {
			bytes += candidate.Bytes
			logger.Info("Prometheus S3 catalog expiry candidate", zap.String("manifest", candidate.Manifest),
				zap.Uint64("first", candidate.First), zap.Uint64("last", candidate.Last), zap.Uint64("bytes", candidate.Bytes))
		}
		if p.metrics != nil {
			p.metrics.Retention.SetCatalogExpiry(plan.RetainedBeforeMS, len(plan.Generations), bytes)
		}
		if p.catalogExpiry != nil && reanchorErr == nil {
			planErr = publisher.CommitCatalogExpiry(ctx, p.catalogExpiry, plan)
		}
	}
	if p.catalogExpiry == nil {
		return planErr
	}
	return errors.Join(reanchorErr, planErr, p.catalogExpiry.Sweep(ctx, p.verifyRemoteRecoveryBase),
		p.catalogExpiry.StageCatalogOrphanRoots(ctx))
}

func (p *PrometheusStore) expireManagedCompact(ctx context.Context) error {
	outbox := p.blockPublication
	outbox.checkpointMu.Lock()
	plan, planErr := p.catalogExpiry.PlanCompactCatalogExpiry(ctx, p.remoteRetentionWindow)
	if planErr == nil {
		if p.metrics != nil {
			var bytes uint64
			for _, g := range plan.Generations {
				bytes += g.Bytes
			}
			p.metrics.Retention.SetCatalogExpiry(plan.RetainedBeforeMS, len(plan.Generations), bytes)
		}
		planErr = p.catalogExpiry.CommitCompactCatalogExpiry(ctx, plan, p.reader)
	}
	outbox.checkpointMu.Unlock()
	if planErr != nil {
		return errors.Join(planErr, p.reclaim.SweepCompactProofs(ctx, p.verifyRemoteRecoveryBase), p.catalogExpiry.Sweep(ctx, p.verifyRemoteRecoveryBase))
	}
	if err := p.publishCompactCheckpoint(ctx); err != nil {
		return errors.Join(err, p.reclaim.SweepCompactProofs(ctx, p.verifyRemoteRecoveryBase))
	}
	return errors.Join(p.reclaim.SweepCompactProofs(ctx, p.verifyRemoteRecoveryBase), p.catalogExpiry.Sweep(ctx, p.verifyRemoteRecoveryBase))
}

func (p *PrometheusStore) reclaimRemoteProofs(ctx context.Context) error {
	if catalog := p.archive.compact; catalog != nil {
		if catalog.cascade {
			if !catalog.cascadeMu.TryLock() {
				return nil
			}
			defer catalog.cascadeMu.Unlock()
			defer catalog.notify()
		}
		var copyErr error
		if p.copyCompact {
			if err := p.reclaim.SyncCompactCatalog(ctx); err != nil {
				copyErr = fmt.Errorf("sync Prometheus compact mirror: %w", err)
			}
		}
		if catalog.replacing {
			return errors.Join(copyErr, p.reclaim.SweepCompactProofs(ctx, p.verifyRemoteRecoveryBase))
		}
		if p.catalogExpiry != nil && p.remoteRetentionWindow > 0 {
			return errors.Join(copyErr, p.expireManagedCompact(ctx))
		}
		err := errors.Join(copyErr, p.publishCompactCheckpoint(ctx), p.reclaim.SweepCompactProofs(ctx, p.verifyRemoteRecoveryBase))
		if p.catalogExpiry != nil {
			return errors.Join(err, p.catalogExpiry.SweepCompactOrphanRoots(ctx, p.verifyRemoteRecoveryBase))
		}
		return err
	}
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
	full.image.close()
	return outbox.publisher.RetireCatalogSeals(ctx, outbox.catalog.prefix, p.journalLease, f, full.manifest)
}

func (p *PrometheusStore) sweepRemoteProofs(ctx context.Context) error {
	return p.reclaim.Sweep(ctx, p.verifyRemoteRecoveryBase)
}

func (p *PrometheusStore) verifyRemoteRecoveryBase(ctx context.Context, base prompart.IntakeCheckpointBase) (v2part.Digest, error) {
	full, err := p.readFullCheckpoint(ctx, base)
	if err != nil {
		return v2part.Digest{}, err
	}
	full.image.close()
	outbox := p.blockPublication
	if base.Compact {
		frontier := p.journalLease.CheckpointFrontier()
		if frontier.Base != base {
			return v2part.Digest{}, prompart.ErrIntakeJournalConflict
		}
		return full.manifest, p.verifyCompactRecovery(ctx, frontier, full)
	}
	if base.FirstLoose != 0 {
		if err := outbox.publisher.VerifyRetiredCatalogSeals(ctx, outbox.catalog.prefix, p.id, base, full.manifest); err != nil {
			return v2part.Digest{}, err
		}
	}
	if base.FirstLoose != base.Through+1 {
		err = outbox.publisher.VerifySealCommit(ctx, p.id, base.Through, full.manifest)
	}
	return full.manifest, err
}

func (p *PrometheusStore) verifyCompactRecovery(ctx context.Context, frontier prompart.IntakeCheckpointFrontier,
	full promFullCheckpoint,
) error {
	catalog := p.archive.compact
	if catalog == nil || !catalog.managed {
		return prompart.ErrS3CatalogCoverage
	}
	publisher := p.blockPublication.publisher
	if err := publisher.VerifyCompactRecoveryBase(ctx, catalog.prefix, p.id, frontier.Base, frontier.Checkpoint, full.manifest, frontier.RetainedBeforeMS); err != nil {
		return err
	}
	if err := p.walkIntakeCheckpoints(ctx, frontier, func(ref prompart.IntakeRetiredLink, _ prompart.IntakeCheckpointIncrement, raw []byte) error {
		link, err := parsePromCheckpointLink(raw, p.id, ref.Through)
		if err != nil {
			return err
		}
		return publisher.VerifySealCommit(ctx, p.id, ref.Through, link.manifest)
	}); err != nil {
		return err
	}
	for first := frontier.Base.Through + 1; first != 0; {
		name := promSequence("request", first)
		raw, err := p.journalLease.Read(ctx, name)
		if errors.Is(err, fs.ErrNotExist) {
			if first <= frontier.Journal {
				return fmt.Errorf("%w: missing compact recovery journal group %s", prompart.ErrS3Incomplete, name)
			}
			return p.journalLease.CheckTail(ctx, name)
		}
		if err != nil {
			return err
		}
		records, err := inputlog.ParseRequestSegment(raw, first)
		next := first + uint64(len(records))
		if err != nil || next <= first || first <= frontier.Checkpoint && next-1 > frontier.Checkpoint ||
			first <= frontier.Journal && next-1 > frontier.Journal {
			return errors.Join(err, fmt.Errorf("%w: journal group crosses a compact recovery frontier", errPromCheckpoint))
		}
		first = next
	}
	return prompart.ErrS3Corrupt
}
