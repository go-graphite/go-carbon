package v2daemon

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

func (cfg PrometheusConfig) managedCompactReclaim() bool {
	return cfg.CompactCatalogPrefix != "" && cfg.RemoteRetention == prompart.S3RetentionReclaim
}

// ValidateCompactCatalog is shared by check-config and store open.
func (cfg PrometheusConfig) ValidateCompactCatalog() error {
	if err := prompart.ValidateCompactDataStorageClass(cfg.CompactDataStorageClass); err != nil {
		return err
	}
	if cfg.CompactExpiryWindow < 0 {
		return errors.New("Prometheus compact-expiry-window must be non-negative")
	}
	if cfg.CompactCascade && !cfg.managedCompactReclaim() &&
		(cfg.CompactCatalogPrefix == "" || cfg.reclaim == nil || !cfg.reclaim.manual || cfg.reclaim.destination == nil) {
		return errors.New("Prometheus compact-cascade requires managed compact reclamation")
	}
	if !cfg.managedCompactReclaim() && (cfg.CompactMirror != nil || cfg.CompactStock != nil || cfg.CompactExpiryWindow != 0) {
		return errors.New("Prometheus compact-mirror, compact-stock and compact-expiry-window require compact-catalog-prefix in reclaim mode")
	}
	if cfg.CompactCatalogPrefix == "" {
		if cfg.RequireManagedCompact {
			return errors.New("managed compact enrollment requires compact-catalog-prefix")
		}
		if cfg.CompactDataStorageClass != "" {
			return errors.New("Prometheus compact-data-storage-class requires compact-catalog-prefix")
		}
		return nil
	}
	if cfg.Archive == nil || cfg.IntakeCheckpointPrefix == "" || cfg.BlockS3 == nil || cfg.JournalS3 == nil {
		return errors.New("Prometheus compact-catalog-prefix requires local archiving and S3 intake checkpoints")
	}
	if err := prompart.ValidateCompactCatalogPrefix(cfg.CompactCatalogPrefix, cfg.BlockS3.CatalogPrefix); err != nil {
		return err
	}
	if cfg.managedCompactReclaim() {
		if cfg.BlockS3.CatalogPrefix != "" || cfg.RemoteRetentionWindow != 0 || cfg.reclaim != nil {
			return errors.New("Prometheus compact reclamation is incompatible with per-seal catalog-prefix and retention-window")
		}
		if !cfg.RequireManagedCompact || cfg.CompactMirror == nil || cfg.CompactStock == nil {
			return errors.New("Prometheus compact-catalog-prefix in reclaim mode requires require-managed-compact, compact-mirror and compact-stock")
		}
		if err := prompart.ValidateCompactReclaimMirror(cfg.BlockS3.Read, *cfg.CompactMirror); err != nil {
			return fmt.Errorf("Prometheus compact-mirror: %w", err)
		}
		if err := cfg.CompactStock.Validate(); err != nil {
			return fmt.Errorf("Prometheus compact-stock: %w", err)
		}
		return nil
	}
	if (cfg.RequireManagedCompact || cfg.reclaim != nil) &&
		(cfg.BlockS3.CatalogPrefix != "" || cfg.RemoteRetentionWindow != 0 ||
			cfg.reclaim != nil && (cfg.reclaim.seals || cfg.reclaim.guard != nil || !cfg.reclaim.manual ||
				cfg.reclaim.expiryWindow < 0 || cfg.reclaim.expiryWindow > 0 && cfg.reclaim.destination == nil)) {
		return errors.New("Prometheus compact-catalog-prefix is incompatible with reclamation outside dedicated compact proof fixtures")
	}
	return nil
}

// The committed archive directories retain pending catalog work across
// retries and shutdown. Admission preparation has its own resumable state.
type promCompactCatalog struct {
	prefix  string
	managed bool
	wake    chan struct{}
	target  atomic.Uint64
	through atomic.Uint64

	cascade   bool
	cascadeMu sync.Mutex // Serializes replacement, mirror/proof maintenance and local expiry.
	replacing bool       // Protect archive payloads until the driver checks the durable hold.

	prepareMu   sync.Mutex
	preparation *promCompactPreparation // Owned by prepareMu.
	committed   []promCheckpointStep    // Pending handoff, owned by checkpointMu.
}

func (p *PrometheusStore) openCompactCatalog(ctx context.Context, prefix string, managedRequired, cascade bool) error {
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
	managed, err := p.blockPublication.publisher.CheckCompactEnrollment(ctx, prefix, p.id, managedRequired)
	if err != nil {
		return fmt.Errorf("open Prometheus compact enrollment: %w", err)
	}
	if cascade {
		if err := os.RemoveAll(filepath.Join(filepath.Dir(p.archive.dir), compactCascadeStage)); err != nil {
			return err
		}
	}
	catalog := &promCompactCatalog{prefix: prefix, managed: managed, wake: make(chan struct{}, 1), cascade: cascade, replacing: cascade}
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
		catalog.notify()
	}
}

func (catalog *promCompactCatalog) notify() {
	select {
	case catalog.wake <- struct{}{}:
	default:
	}
}

// Local expiry cannot remove any archive or seal above the acknowledged
// catalog boundary. Older archive inputs keep their recovery manifests.
func (p *PrometheusStore) compactArchivePinned(last uint64) bool {
	return p.archive.compact != nil && last > p.archive.compact.through.Load()
}

func (p *PrometheusStore) runCompactCatalog(ctx context.Context, done chan<- struct{}, retryDelay time.Duration) {
	defer close(done)
	catalog := p.archive.compact
	if retryDelay == 0 {
		retryDelay = time.Second
	}
	delay := retryDelay
	for ctx.Err() == nil {
		err := p.publishCompactCatalog(ctx)
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			delay = retryDelay
			if catalog.through.Load() < catalog.target.Load() &&
				(p.reclaim == nil || p.journalLease.CheckpointFrontier().Base.Catalog.Through >= catalog.through.Load()) {
				continue
			}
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

func (p *PrometheusStore) publishCompactCatalog(ctx context.Context) error {
	catalog := p.archive.compact
	if catalog.cascade {
		catalog.cascadeMu.Lock()
		defer catalog.cascadeMu.Unlock()
		if handled, err := p.cascadeCompactArchives(ctx); handled || err != nil {
			return err
		}
	}
	// Give a managed checkpoint room to cover the previous publication
	// before advancing the catalog again, including after a restart.
	if p.reclaim == nil || p.journalLease.CheckpointFrontier().Base.Catalog.Through >= catalog.through.Load() {
		if err := p.publishCompletedArchives(ctx); err != nil {
			return err
		}
	}
	return p.publishCompactCheckpoint(ctx)
}

func (p *PrometheusStore) publishCompletedArchives(ctx context.Context) error {
	catalog := p.archive.compact
	after, target := catalog.through.Load(), catalog.target.Load()
	if after >= target {
		return nil
	}
	files, err := promCommittedFiles(p.archive.dir, "archive")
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
		backfill := errors.Is(err, prompart.ErrUnverifiedFloatArchive)
		if err != nil && !backfill {
			return err
		}
		if first != after+1 {
			return fmt.Errorf("append Prometheus compact archive [%d,%d] after frontier %d", first, file.sequence, after)
		}
		if backfill {
			sealEnds, err = p.backfillCompactArchive(ctx, file, first)
		} else {
			err = p.blockPublication.publisher.PublishCatalogArchive(ctx, catalog.prefix, file.path, p.id, first, file.sequence, v2part.Digest{}, p.journalLease)
		}
		if err != nil {
			return err
		}
		after = file.sequence
		if p.metrics != nil {
			p.metrics.SetCompactCatalogThrough(after)
		}
		catalog.through.Store(after)
		if p.writerCache == nil {
			for _, last := range sealEnds {
				p.retireArchiveInput(promArchiveInput{
					file:  promRecoveryFile{path: filepath.Join(p.parts, promSequence("seal", last)), sequence: last},
					first: first,
				})
				first = last + 1
			}
		}
		if p.reclaim != nil {
			return nil // Leave room for journal, checkpoint and base proof children.
		}
	}
	if after != target {
		return fmt.Errorf("missing completed Prometheus compact archive at frontier %d", target)
	}
	return nil
}

func (p *PrometheusStore) backfillCompactArchive(ctx context.Context, file promRecoveryFile, first uint64) (_ []uint64, err error) {
	outbox := p.blockPublication
	stage := filepath.Join(filepath.Dir(p.archive.dir), ".compact-backfill")
	if err := os.RemoveAll(stage); err != nil {
		return nil, err
	}
	if err := os.Mkdir(stage, 0700); err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(stage)) }()
	seals, err := promCommittedFiles(p.parts, "seal")
	if err != nil {
		return nil, err
	}
	var views []prompart.FloatSeal
	defer func() {
		for _, view := range views {
			err = errors.Join(err, view.Close())
		}
	}()
	var ends []uint64
	next := first
	for _, seal := range seals {
		if seal.sequence < first || seal.sequence > file.sequence {
			continue
		}
		dir := filepath.Join(stage, promSequence("seal", seal.sequence))
		if err := outbox.publisher.RestoreIntakeSeal(ctx, dir, p.id, next, seal.sequence); err != nil {
			return nil, err
		}
		view, err := prompart.OpenFloatSeal(ctx, dir, p.id, next, seal.sequence, false)
		if err != nil {
			return nil, err
		}
		views = append(views, view)
		ends = append(ends, seal.sequence)
		next = seal.sequence + 1
	}
	if next-1 != file.sequence {
		return nil, fmt.Errorf("missing canonical inputs for Prometheus archive [%d,%d]", first, file.sequence)
	}
	rebuilt := filepath.Join(stage, "archive")
	view, _, err := prompart.PublishVerifiedFloatArchive(ctx, rebuilt, p.id, first, file.sequence, views, ends, false, nil)
	if err != nil {
		return nil, err
	}
	if err := view.Close(); err != nil {
		return nil, err
	}
	if err := prompart.VerifyBackfilledFloatArchive(file.path, rebuilt, p.id, file.sequence); err != nil {
		return nil, err
	}
	return ends, outbox.publisher.PublishCatalogArchive(ctx, p.archive.compact.prefix, rebuilt, p.id, first, file.sequence, v2part.Digest{}, p.journalLease)
}

const promCompactCheckpointTimeout = time.Minute

// A compact checkpoint has separate admission and archive boundaries. The
// archive may lag the latest sealed checkpoint if the writer is busy.
func (p *PrometheusStore) publishCompactCheckpoint(ctx context.Context) error {
	return p.publishCompactCheckpointBatch(ctx, nil)
}

func (p *PrometheusStore) publishCompactCheckpointBatch(ctx context.Context, take func() error) (err error) {
	catalog := p.archive.compact
	if catalog.through.Load() == 0 || catalog.managed && p.reclaim == nil {
		return nil
	}
	catalog.prepareMu.Lock()
	defer catalog.prepareMu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, promCompactCheckpointTimeout)
	defer cancel()
	// Leave time for the optional local snapshot after a discovery or
	// replay batch expires. Checkpoint publication can continue during both.
	workCtx := ctx
	if p.writerCache != nil {
		var stopWork context.CancelFunc
		workCtx, stopWork = context.WithTimeout(ctx, promCompactCheckpointTimeout-5*time.Second)
		defer stopWork()
		defer func() {
			if w := catalog.preparation; err != nil && w != nil && w.dirty && ctx.Err() == nil {
				if saveErr := p.saveCompactPreparation(ctx, w); saveErr != nil {
					zapwriter.Logger("prometheus").Warn("cache Prometheus compact preparation", zap.Error(saveErr))
				} else {
					w.dirty = false
				}
			}
		}()
	}

	outbox := p.blockPublication
	frontier := p.journalLease.CheckpointFrontier()
	if !catalog.cascade && frontier.RetainedBeforeMS == 0 && frontier.Base.Compact && catalog.through.Load() <= frontier.Base.Catalog.Through &&
		(!catalog.managed || frontier.Checkpoint == frontier.Base.Through) {
		return nil
	}
	anchor, err := outbox.publisher.CompactCheckpointAnchor(ctx, catalog.prefix, p.id)
	if err != nil {
		return err
	}
	if anchor.Through != catalog.through.Load() || anchor.Through > frontier.Checkpoint {
		return fmt.Errorf("%w: compact archive boundary %d disagrees with checkpoint %d", prompart.ErrS3CatalogCoverage, anchor.Through, frontier.Checkpoint)
	}
	if frontier.Base.Compact && anchor == frontier.Base.Catalog && frontier.Checkpoint == frontier.Base.Through {
		return nil
	}
	target := compactCheckpointTarget(frontier, anchor, catalog.managed)
	if target.Checkpoint > frontier.Base.Through {
		outbox.checkpointMu.Lock()
		steps := catalog.committed
		catalog.committed = nil
		outbox.checkpointMu.Unlock()
		if err := p.advanceCompactPreparation(workCtx, target, steps, take); err != nil {
			return err
		}
	}

	// Catch up to any checkpoints committed during preparation, then use
	// the same locked publication and owner CAS as a one-shot build.
	outbox.checkpointMu.Lock()
	defer outbox.checkpointMu.Unlock()
	current := p.journalLease.CheckpointFrontier()
	if current.Base != frontier.Base || current.RetainedBeforeMS != frontier.RetainedBeforeMS || anchor.Through != catalog.through.Load() {
		return prompart.ErrIntakeJournalConflict
	}
	frontier = current
	target = compactCheckpointTarget(frontier, anchor, catalog.managed)
	if p.catalogExpiry != nil && frontier.RetainedBeforeMS != 0 && target.Checkpoint > frontier.Base.Through {
		held, err := p.catalogExpiry.HoldsCompactExpiryBase(ctx, frontier.Base)
		if err != nil || held {
			return err
		}
	}

	var image, previous *promCheckpointImage
	defer func() { image.close() }()
	var manifest v2part.Digest
	w := catalog.preparation
	if target.Checkpoint == frontier.Base.Through {
		full, err := p.readWriterFullCheckpoint(ctx, frontier.Base)
		if err != nil {
			return err
		}
		previous = full.image
		defer previous.close()
		image, manifest, err = p.rebindFullCheckpoint(ctx, full, anchor)
		if err != nil {
			return err
		}
	} else {
		steps := catalog.committed
		catalog.committed = nil
		if err := p.advanceCompactPreparation(workCtx, target, steps, take); err != nil {
			return err
		}
		w = catalog.preparation
		if err := p.verifyFullCheckpointBoundary(ctx, target.Checkpoint, w.boundary); err != nil {
			return err
		}
		image, err = w.state.encodeFullCheckpoint(ctx, p.checkpointScope, w.applied.Through, w.manifest, anchor)
		if err != nil {
			return err
		}
		manifest, previous = w.manifest, w.previous
		if catalog.managed && previous == nil && frontier.Base.Through != 0 {
			full, err := p.readWriterFullCheckpoint(ctx, frontier.Base)
			if err != nil {
				return err
			}
			w.previous, previous = full.image, full.image
		}
	}
	base := prompart.IntakeCheckpointBase{
		Through: target.Checkpoint, Link: target.Digest, Digest: image.digest,
		Catalog: anchor, FirstLoose: anchor.Through + 1, Compact: true,
	}
	if catalog.managed {
		var groups []prompart.IntakeRetiredGroup
		var links []prompart.IntakeRetiredLink
		if base.Through > frontier.Base.Through {
			groups = w.groups
			links = make([]prompart.IntakeRetiredLink, len(w.proofs))
			for i, ref := range w.proofs {
				links[len(links)-1-i] = ref
			}
		}
		var previousReader *io.SectionReader
		if previous != nil {
			previousReader = previous.SectionReader
		}
		if err := p.reclaim.StageCompact(ctx, frontier, base, manifest, groups, links, previousReader,
			func(last uint64) string { return filepath.Join(p.archive.dir, promSequence("archive", last)) }); err != nil {
			return err
		}
	}
	if catalog.managed && frontier.Base.Compact && base.Through == frontier.Base.Through {
		err = outbox.publisher.PutReboundCompactCheckpointBase(ctx, p.checkpointPrefix, catalog.prefix, p.id, frontier.Base, base, image.SectionReader)
	} else {
		err = outbox.publisher.PutIntakeCheckpointBase(ctx, p.checkpointPrefix, p.id, base, manifest, image.SectionReader)
	}
	if err != nil {
		return err
	}
	useWriterBase := p.writerCache != nil && !catalog.managed
	if !useWriterBase {
		if err := outbox.publisher.ReadIntakeCheckpointBase(ctx, p.checkpointPrefix, p.id, base, io.Discard); err != nil {
			return err
		}
	}
	// PUT and any required origin readback pin the same bytes as the spool.
	full, err := p.parseFullCheckpointBase(ctx, image, base)
	if err != nil {
		return err
	}
	if catalog.managed {
		proposed := frontier
		proposed.Base = base
		if base.Through > frontier.Base.Through {
			proposed.Increment = prompart.IntakeCheckpointIncrement{}
		}
		if err := p.verifyCompactRecovery(ctx, proposed, full); err != nil {
			return err
		}
		if err := p.reclaim.CommitCompactCheckpoint(ctx, frontier, base); err != nil {
			return err
		}
	} else if err := outbox.publisher.CommitCatalogCheckpointBase(ctx, catalog.prefix, p.journalLease, frontier, base); err != nil {
		return err
	}
	if useWriterBase {
		if err := installVerifiedCheckpoint(filepath.Join(p.checkpoints, promWriterFullCheckpointName), image.SectionReader); err != nil {
			zapwriter.Logger("prometheus").Warn("cache Prometheus compact checkpoint", zap.Error(err))
		}
	}
	if w != nil && w.base == frontier.Base {
		if catalog.managed {
			w.committed(base, image)
			image = nil // The preparer owns the image for the next retirement proof.
		} else {
			w.committed(base, nil)
		}
	}
	p.removeCompactPreparation()
	return nil
}

func compactCheckpointTarget(frontier prompart.IntakeCheckpointFrontier, anchor prompart.IntakeCatalogAnchor, managed bool) prompart.IntakeCheckpointFrontier {
	if managed && frontier.Base.Compact && anchor != frontier.Base.Catalog && anchor.Through <= frontier.Base.Through {
		frontier.Checkpoint, frontier.Digest = frontier.Base.Through, frontier.Base.Link
		frontier.Increment = prompart.IntakeCheckpointIncrement{}
	}
	return frontier
}
