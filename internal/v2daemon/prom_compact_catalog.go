package v2daemon

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

// ValidateCompactCatalog is shared by check-config and store open. Compact
// query coverage cannot yet serve a writable recovery anchor.
func (cfg PrometheusConfig) ValidateCompactCatalog() error {
	if cfg.CompactCatalogPrefix == "" {
		return nil
	}
	if cfg.Archive == nil || cfg.IntakeCheckpointPrefix == "" || cfg.BlockS3 == nil || cfg.JournalS3 == nil {
		return errors.New("Prometheus compact-catalog-prefix requires local archiving and S3 intake checkpoints")
	}
	if cfg.WriterSealCacheBytes != 0 || cfg.RemoteRetention == prompart.S3RetentionReclaim || cfg.reclaim != nil {
		return errors.New("Prometheus compact-catalog-prefix is incompatible with the writer seal cache and managed reclamation")
	}
	return prompart.ValidateCompactCatalogPrefix(cfg.CompactCatalogPrefix, cfg.BlockS3.CatalogPrefix)
}

// Only the high-water mark travels in memory. The committed archive
// directories retain all pending work across retries and shutdown.
type promCompactCatalog struct {
	prefix  string
	wake    chan struct{}
	target  atomic.Uint64
	through atomic.Uint64
}

func (p *PrometheusStore) openCompactCatalog(ctx context.Context, prefix string) error {
	if prefix == "" {
		return nil
	}
	frontier, err := p.blockPublication.publisher.CompactCatalogFrontier(ctx, prefix, p.id)
	if err != nil {
		return fmt.Errorf("open Prometheus compact catalog: %w", err)
	}
	if frontier > p.checkpointRemote {
		return fmt.Errorf("Prometheus compact catalog frontier %d exceeds checkpoint %d", frontier, p.checkpointRemote)
	}
	catalog := &promCompactCatalog{prefix: prefix, wake: make(chan struct{}, 1)}
	catalog.through.Store(frontier)
	p.archive.compact = catalog
	if p.metrics != nil {
		p.metrics.SetCompactCatalogThrough(frontier)
	}
	return nil
}

func (p *PrometheusStore) noteCompactArchive(last uint64) {
	if catalog := p.archive.compact; catalog != nil {
		if p.metrics != nil {
			p.metrics.SetCompactCatalogTarget(last)
		}
		catalog.target.Store(last)
		select {
		case catalog.wake <- struct{}{}:
		default:
		}
	}
}

// Local expiry cannot remove any archive or seal above the acknowledged
// catalog boundary. Older archive inputs keep their recovery manifests.
func (p *PrometheusStore) compactArchivePinned(last uint64) bool {
	return p.archive.compact != nil && last > p.archive.compact.through.Load()
}

func (p *PrometheusStore) runCompactCatalog(ctx context.Context, done chan<- struct{}) {
	defer close(done)
	catalog := p.archive.compact
	delay := time.Second
	for ctx.Err() == nil {
		err := p.publishCompletedArchives(ctx)
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			delay = time.Second
			select {
			case <-ctx.Done():
			case <-catalog.wake:
			}
			continue
		}
		if p.metrics != nil {
			p.metrics.CompactCatalogFailure()
		}
		zapwriter.Logger("prometheus").Warn("publish Prometheus compact catalog", zap.Error(err))
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
		delay = min(2*delay, time.Minute)
	}
}

func (p *PrometheusStore) publishCompletedArchives(ctx context.Context) error {
	catalog := p.archive.compact
	after, target := catalog.through.Load(), catalog.target.Load()
	if after >= target {
		return nil
	}
	files, err := promCommittedFiles(p.archive.dir, "archive", true)
	if err != nil {
		return err
	}
	for _, file := range files {
		if file.sequence <= after || file.sequence > target {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		first, sealEnds, err := prompart.VerifiedFloatArchiveInputs(file.path, p.id, file.sequence)
		if err != nil {
			return err
		}
		if first != after+1 {
			return fmt.Errorf("append Prometheus compact archive [%d,%d] after frontier %d", first, file.sequence, after)
		}
		if err := p.blockPublication.publisher.PublishCatalogArchive(ctx, catalog.prefix, file.path, p.id, first, file.sequence, v2part.Digest{}, p.journalLease); err != nil {
			return err
		}
		after = file.sequence
		if p.metrics != nil {
			p.metrics.SetCompactCatalogThrough(after)
		}
		catalog.through.Store(after)
		for _, last := range sealEnds {
			p.retireArchiveInput(promArchiveInput{
				file:  promRecoveryFile{path: filepath.Join(p.parts, promSequence("seal", last)), sequence: last},
				first: first,
			})
			first = last + 1
		}
	}
	if after != target {
		return fmt.Errorf("missing completed Prometheus compact archive at frontier %d", target)
	}
	return nil
}
