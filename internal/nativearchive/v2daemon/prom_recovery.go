package v2daemon

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/klauspost/compress/zstd"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

type promRecoveryFile struct {
	path     string
	sequence uint64
	first    uint64
}

// promRecoveryFiles lists committed entries before the owner starts and
// removes staging leftovers. A running owner uses promCommittedFiles.
func promRecoveryFiles(dir, prefix string, isDir bool) ([]promRecoveryFile, error) {
	return promSequenceFiles(dir, prefix, isDir, true)
}

// promCommittedFiles lists committed entries while the owner runs. It leaves
// staging entries to the workers that are still writing them.
func promCommittedFiles(dir, prefix string) ([]promRecoveryFile, error) {
	return promSequenceFiles(dir, prefix, true, false)
}

func promSequenceFiles(dir, prefix string, isDir, recovering bool) ([]promRecoveryFile, error) {
	var files []promRecoveryFile
	err := promSequenceEntries(dir, prefix, isDir, recovering, func(path string, sequence uint64) error {
		files = append(files, promRecoveryFile{path: path, sequence: sequence})
		return nil
	})
	return files, err
}

const promRecoveryLanes = 4

type promRecoveryView struct {
	file       promRecoveryFile
	first      uint64
	seal       prompart.FloatSeal
	checkpoint []byte
	compressed bool
	err        error
}

// A recovery uses one pool for archive and checkpoint opens and for warming
// compact checkpoints. Only the recovery goroutine submits work.
type promRecoveryPool struct {
	lanes int
	jobs  chan func()
	group sync.WaitGroup
}

func newPromRecoveryPool() *promRecoveryPool {
	pool := &promRecoveryPool{lanes: min(promRecoveryLanes, runtime.GOMAXPROCS(0))}
	if pool.lanes > 1 {
		pool.jobs = make(chan func())
		for range pool.lanes {
			pool.group.Go(func() {
				for work := range pool.jobs {
					work()
				}
			})
		}
	}
	return pool
}

func (pool *promRecoveryPool) close() {
	if pool.jobs != nil {
		close(pool.jobs)
		pool.group.Wait()
	}
}

func (pool *promRecoveryPool) run(count int, work func(int)) {
	if pool.jobs == nil || count == 1 {
		for i := range count {
			work(i)
		}
		return
	}
	var batch sync.WaitGroup
	batch.Add(count)
	for i := range count {
		pool.jobs <- func() {
			defer batch.Done()
			work(i)
		}
	}
	batch.Wait()
}

// Open independent generations in bounded batches. Apply their effects in
// frontier order, and release every view that the caller did not adopt.
func (pool *promRecoveryPool) recoverViews(files []promRecoveryFile, lanes int, open func(*promRecoveryView), apply func(*promRecoveryView) error) (int, error) {
	var views [promRecoveryLanes]promRecoveryView
	var completed int
	first := uint64(1)
	for batch := range slices.Chunk(files, lanes) {
		for i, file := range batch {
			views[i] = promRecoveryView{file: file, first: file.start(first)}
			first = file.sequence + 1
		}
		pool.run(len(batch), func(i int) { open(&views[i]) })

		for i := range batch {
			view := &views[i]
			err := view.err
			if err == nil {
				err = apply(view)
			}
			if err != nil {
				for j := i; j < len(batch); j++ {
					err = errors.Join(err, views[j].seal.Close())
				}
				return completed, err
			}
			// Ownership transferred to apply. Drop checkpoint buffers before
			// starting another batch.
			*view = promRecoveryView{}
			completed++
		}
	}
	return completed, nil
}

func (file promRecoveryFile) start(fallback uint64) uint64 {
	if file.first != 0 {
		return file.first
	}
	return fallback
}

func afterCompactBase(files []promRecoveryFile, through uint64) []promRecoveryFile {
	for len(files) != 0 && files[0].sequence <= through {
		files = files[1:]
	}
	if len(files) != 0 {
		files[0].first = through + 1
	}
	return files
}

const promJournalRenewInterval = 5 * time.Second

// Opening and verifying large compact inventories can exceed an owner lease
// interval even when each object request is bounded.
func (p *PrometheusStore) keepJournalLease(ctx context.Context) (context.Context, func() error) {
	ctx, cancel := context.WithCancelCause(ctx)
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		renew := time.NewTicker(promJournalRenewInterval)
		defer renew.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stop:
				return
			case <-renew.C:
				if err := p.journalLease.Check(ctx); err != nil {
					cancel(err)
					return
				}
			}
		}
	}()
	return ctx, func() error {
		close(stop)
		<-done
		err := context.Cause(ctx)
		cancel(nil)
		return err
	}
}

func (p *PrometheusStore) restoreOwner(ctx context.Context, bootstrap, requireExisting bool) (err error) {
	if p.archive.compact != nil {
		var finish func() error
		ctx, finish = p.keepJournalLease(ctx)
		defer func() {
			err = errors.Join(err, finish())
		}()
	}
	if p.checkpointPrefix != "" {
		if bootstrap || p.journalLease.CheckpointFrontier().Base.Through != 0 ||
			p.archive.compact != nil && p.archive.compact.through.Load() != 0 {
			if err := p.restoreIntakeCheckpoint(ctx, requireExisting); err != nil {
				return fmt.Errorf("restore Prometheus S3 intake checkpoint: %w", err)
			}
		} else if _, err := p.restoreJournalArchive(ctx, requireExisting); err != nil {
			return err
		}
	}
	return p.recover(ctx)
}

func (p *PrometheusStore) recover(ctx context.Context) error {
	logger := zapwriter.Logger("prometheus")
	start := time.Now()
	pool := newPromRecoveryPool()
	defer pool.close()
	journal, err := promRecoveryFiles(p.journal, "request", false)
	if err != nil {
		return err
	}
	generations, err := promRecoveryFiles(p.parts, "seal", true)
	if err != nil {
		return err
	}
	if floor := p.archive.compactBaseThrough; floor != 0 {
		generations = afterCompactBase(generations, floor)
	}
	if p.archive.compactTail != nil {
		kept := generations[:0]
		for _, file := range generations {
			if _, keep := p.archive.compactTail[file.sequence]; keep {
				kept = append(kept, file)
			} else if err := prompart.QuarantineCompactCache(file.path); err != nil {
				return err
			}
		}
		generations = kept
	}
	if p.retainedSealStarts != nil {
		retained := generations[:0]
		for _, file := range generations {
			if file.sequence < p.fullCheckpoint.FirstLoose {
				first, present := p.retainedSealStarts[file.sequence]
				if !present {
					if file.sequence > p.recoveryArchivedThrough {
						continue
					}
					// A warm local archive can still refer to a retired
					// stub. Its samples are independent of remote expiry.
					first, err = prompart.LocalFloatGenerationFirst(file.path, p.id, file.sequence, false)
					if err != nil {
						return err
					}
				}
				file.first = first
			}
			retained = append(retained, file)
		}
		generations = retained
	}
	if full := p.fullCheckpoint; full != nil {
		for len(journal) != 0 && journal[0].sequence <= full.Through {
			journal = journal[1:]
		}
	}
	archivesStart := time.Now()
	if err := p.recoverArchives(ctx, pool, generations); err != nil {
		return err
	}
	archivesOpen := time.Since(archivesStart)
	if err := p.verifyArchivedPublications(ctx); err != nil {
		return err
	}
	p.retired, err = p.readJournalRetirement()
	if err != nil {
		return err
	}
	var retirementIndex int
	if p.retired.through > p.archive.compactBaseThrough {
		for retirementIndex < len(generations) && generations[retirementIndex].sequence < p.retired.through {
			retirementIndex++
		}
		if retirementIndex == len(generations) || generations[retirementIndex].sequence != p.retired.through {
			return errors.New("Prometheus journal retirement has no matching seal")
		}
		retirementIndex++
	}

	scanTime := time.Since(start)
	checkpointStart := time.Now()
	covered, valid, seals, checkpointErr := p.openCheckpoints(ctx, pool, generations, journal)
	if err := ctx.Err(); err != nil {
		return err
	}
	if checkpointErr != nil {
		if valid < retirementIndex {
			return fmt.Errorf("recover retired Prometheus journal through %d: %w", p.retired.through, checkpointErr)
		}
		logger.Info("rebuild Prometheus seal checkpoints", zap.Error(checkpointErr))
		p.latest = promLatest{tokens: make(map[string]uint64), points: make(map[string]promLatestPoint)}
		clear(p.tenantMax)
		clear(p.heads)
		clear(p.aux.tenants)
		clear(p.rulerGenerations)
		p.checkpointChain = v2part.Digest{}
		// Once an older prefix has been retired it cannot be replayed.
		// Reopen that valid prefix, then use the journal for the suffix.
		if retirementIndex == 0 {
			valid = 0
		}
		covered, _, seals, err = p.openCheckpoints(ctx, pool, generations[:valid], journal)
		if err != nil {
			return err
		}
	}
	checkpointTime := time.Since(checkpointStart)
	openStart := time.Now()

	p.sealed, p.sequence = p.archive.compactBaseThrough, p.archive.compactBaseThrough
	first := p.sealed + 1
	for i, file := range generations[:valid] {
		p.installRecoveredSeal(file, file.start(first), seals[i])
		p.sealed, p.sequence = file.sequence, file.sequence
		first = file.sequence + 1
	}
	if p.retireJournal && p.sequence != 0 && (covered != 0 || p.sequence != p.retired.through) {
		groups := make([]promCheckpointGroup, 0, covered)
		for _, file := range journal[:covered] {
			groups = append(groups, promCheckpointGroup{first: file.sequence})
		}
		retired := p.retireCheckpointedJournal(p.sequence, p.checkpointChain, groups)
		if retired.through != 0 {
			p.retired = retired
		}
	}
	suffix := generations[valid:]
	rebuild := make([]prompart.FloatSeal, len(suffix))
	for i, file := range suffix {
		first = file.start(first)
		view, err := p.openRecoverySeal(ctx, file, first, false)
		if err != nil {
			return fmt.Errorf("recover Prometheus seal %d: %w", file.sequence, err)
		}
		rebuild[i] = view
		p.installRecoveredSeal(file, first, view)
		p.sealed = file.sequence
		first = file.sequence + 1
	}
	openTime := time.Since(openStart)
	frontier := p.sealed
	replayStart := time.Now()
	err = p.replayJournal(ctx, journal[covered:], suffix, rebuild)
	if err == nil {
		p.pruneRecoveredArchives(generations)
		p.retention.reclaims = p.reclaimPrometheusExpiries(p.retention.reclaims)
		logger.Info("recovered Prometheus owner",
			zap.Uint64("sealed_frontier", frontier), zap.Uint64("sequence", p.sequence),
			zap.Int("checkpoint_groups", covered), zap.Int("replayed_groups", len(journal)-covered),
			zap.Duration("directory_scan", scanTime), zap.Duration("archives_open", archivesOpen),
			zap.Duration("checkpoint_load", checkpointTime),
			zap.Duration("sealed_publish", openTime), zap.Duration("journal_replay", time.Since(replayStart)))
		if p.compactLocalCheckpoints() {
			if p.checkpointStage != nil {
				p.checkpointStage("before-warm")
			}
			started := time.Now()
			parts, warmErr := p.reader.WarmRecentFloatSeals(ctx, pool.run)
			if p.checkpointStage != nil {
				p.checkpointStage("after-warm")
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if parts != 0 {
				fields := []zap.Field{zap.Int("parts", parts), zap.Duration("elapsed", time.Since(started))}
				if warmErr != nil {
					logger.Warn("warm recovered Prometheus seals", append(fields, zap.Error(warmErr))...)
				} else {
					logger.Info("warmed recovered Prometheus seals", fields...)
				}
			}
		}
	}
	return err
}

func (p *PrometheusStore) openCheckpoints(ctx context.Context, pool *promRecoveryPool, generations, journal []promRecoveryFile) (_ int, _ int, _ []prompart.FloatSeal, err error) {
	var covered int
	full := p.fullCheckpoint
	if full != nil {
		if err := p.applyFullCheckpoint(ctx, *full); err != nil {
			return 0, 0, nil, err
		}
	}
	var auxiliary promCheckpointAuxReplay
	defer auxiliary.close()
	seals := make([]prompart.FloatSeal, 0, len(generations))
	defer func() {
		if err != nil {
			for _, seal := range seals {
				err = errors.Join(err, seal.Close())
			}
		}
	}()
	lanes := pool.lanes
	if p.journalLease != nil || p.blockPublication != nil {
		// Keep the lease check and remote publication verification ordered.
		lanes = 1
	}
	valid, err := pool.recoverViews(generations, lanes, func(view *promRecoveryView) {
		if p.journalLease != nil {
			if view.err = p.journalLease.Check(ctx); view.err != nil {
				return
			}
		}
		if view.err = ctx.Err(); view.err != nil {
			return
		}
		if full != nil && view.file.sequence > p.checkpointRemote {
			view.err = errors.New("seal beyond verified S3 checkpoint")
			return
		}
		coveredByBase := full != nil && view.file.sequence <= full.Through
		view.seal, view.err = p.openRecoverySeal(ctx, view.file, view.first, !coveredByBase)
		if view.err != nil || coveredByBase {
			return
		}
		view.checkpoint, view.compressed, view.err = p.readWriterCheckpoint(ctx, view.file.sequence)
	}, func(view *promRecoveryView) error {
		if full != nil && view.file.sequence <= full.Through {
			if view.file.sequence == full.Through && view.seal.ManifestDigest() != full.manifest {
				return errPromCheckpoint
			}
			seals = append(seals, view.seal)
			return nil
		}
		groups, err := p.applyCheckpoint(ctx, view.seal, view.first, view.file.sequence,
			journal[covered:], &auxiliary, view.checkpoint, view.compressed)
		if err != nil {
			return err
		}
		covered += groups
		seals = append(seals, view.seal)
		return nil
	})
	if err != nil {
		return 0, valid, nil, err
	}
	return covered, len(seals), seals, nil
}

func (p *PrometheusStore) replayJournal(ctx context.Context, journal, generations []promRecoveryFile, rebuild []prompart.FloatSeal) error {
	if len(journal) == 0 && p.sequence == p.sealed {
		return nil
	}
	decoder, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(256<<20))
	if err != nil {
		return err
	}
	defer decoder.Close()
	var raw []byte
	var auxiliary promRequest
	replay := promJournalReplay{ruler: func(tenant string, receipt *promRulerReceipt) error {
		auxiliary.tenant, auxiliary.ruler = tenant, receipt
		return p.restoreRulerReceipt(tenant, receipt)
	}}
	var rebuilding int
	for _, file := range journal {
		if p.journalLease != nil {
			if err := p.journalLease.Check(ctx); err != nil {
				return err
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		first := file.sequence
		if first != p.sequence+1 {
			return fmt.Errorf("expected Prometheus request offset %d, found %d", p.sequence+1, first)
		}
		frame, err := os.ReadFile(file.path)
		if err != nil {
			return fmt.Errorf("recover Prometheus request %d: %w", first, err)
		}
		records, err := inputlog.ParseRequestSegment(frame, first)
		if err != nil {
			return fmt.Errorf("recover Prometheus request %d: %w", first, err)
		}
		last := first + uint64(len(records)) - 1
		var batches map[string][]prom.WriteSeries
		if first > p.sealed {
			batches = make(map[string][]prom.WriteSeries)
		} else if rebuilding >= len(rebuild) || last > generations[rebuilding].sequence {
			return errors.New("Prometheus seal splits a durable request group")
		}
		hasAux := false
		auxiliaryStart := len(p.delta.auxiliary)
		for _, record := range records {
			raw, err = decoder.DecodeAll(record, raw[:0])
			if err != nil {
				return err
			}
			auxiliary = promRequest{}
			var batchTenant string
			var offset int
			err = replay.visit(raw, batches != nil, func(tenant string, series prom.WriteSeries, last points.Point, h *histogramwire.Histogram) {
				p.latest.note(p.latest.encode(series.Name), last, h)
				p.noteTenantMax(tenant, last.Timestamp, true)
				if batches != nil {
					if batchTenant == "" {
						batchTenant, offset = tenant, len(batches[tenant])
					}
					batches[tenant] = append(batches[tenant], series)
				}
			}, func(tenant string, batch publicprom.AuxiliaryBatch, arrival int64) {
				hasAux = true
				auxiliary.tenant, auxiliary.aux, auxiliary.arrival = tenant, batch, arrival
				p.aux.apply(tenant, batch, arrival)
			}, func(tenant string, raw []byte) error {
				hasAux = true
				auxiliary.tenant, auxiliary.head = tenant, raw
				return p.restorePromHead(tenant, raw)
			})
			if err != nil {
				return err
			}
			hasAux = hasAux || auxiliary.ruler != nil
			if p.portableCheckpoint && auxiliary.tenant != "" {
				p.delta.auxiliary = appendPromCheckpointAuxiliary(p.delta.auxiliary, auxiliary)
			}
			for ordinal, late := range replay.late {
				series := batches[batchTenant][offset:]
				if ordinal >= len(series) {
					return errors.New("Prometheus journal late sample row out of bounds")
				}
				series[ordinal].Late = late
			}
		}
		group := promCheckpointGroup{first: first, auxiliary: hasAux}
		// Managed recovery already reconciled this exact frame with S3.
		if p.reclaim != nil && p.archive.compact != nil && p.archive.compact.managed {
			group.pin = sha256.Sum256(frame)
		}
		p.delta.groups = append(p.delta.groups, group)
		p.sequence = last
		if batches == nil {
			if last == generations[rebuilding].sequence {
				delta := p.takeCheckpoint()
				p.checkpointChain = p.saveCheckpoint(ctx, rebuild[rebuilding], delta.groups[0].first, last, p.checkpointChain, delta)
				if p.retireJournal && p.checkpointChain != (v2part.Digest{}) && p.retired.through == delta.groups[0].first-1 {
					if retired := p.retireCheckpointedJournal(last, p.checkpointChain, delta.groups); retired.through != 0 {
						p.retired = retired
					}
				}
				rebuilding++
			}
			continue
		}
		p.bytes += len(p.delta.auxiliary) - auxiliaryStart
		if err := p.publishHead(batches); err != nil {
			return err
		}
		// A crash can leave more than one generation's worth of unsealed
		// groups. Recover them at the live seal boundary.
		if p.rows >= p.maxRows || p.bytes >= promPendingBytes {
			p.startSeal()
			p.finishSeal(<-p.sealing)
			if p.err != nil {
				return p.err
			}
		}
	}
	if p.sealed > p.sequence {
		return errors.New("Prometheus seal is ahead of the durable journal")
	}
	return nil
}

type promCheckpointAuxReplay struct {
	decoder *zstd.Decoder
	replay  promJournalReplay
	raw     []byte
}

func (r *promCheckpointAuxReplay) close() {
	if r.decoder != nil {
		r.decoder.Close()
	}
}

func (r *promCheckpointAuxReplay) restore(p *PrometheusStore, file promRecoveryFile, size uint64) error {
	if r.decoder == nil {
		var err error
		r.decoder, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(256<<20))
		if err != nil {
			return err
		}
	}
	records, err := inputlog.ReadRequestSegment(file.path, file.sequence)
	if err != nil {
		return err
	}
	if uint64(len(records)) != size {
		return errPromCheckpoint
	}
	var found bool
	r.replay.ruler = func(tenant string, receipt *promRulerReceipt) error {
		found = true
		return p.restoreRulerReceipt(tenant, receipt)
	}
	for _, record := range records {
		r.raw, err = r.decoder.DecodeAll(record, r.raw[:0])
		if err != nil {
			return err
		}
		err = r.replay.visit(r.raw, false, nil, func(tenant string, batch publicprom.AuxiliaryBatch, arrival int64) {
			found = true
			p.aux.apply(tenant, batch, arrival)
		}, func(tenant string, raw []byte) error {
			found = true
			return p.restorePromHead(tenant, raw)
		})
		if err != nil {
			return err
		}
	}
	if !found {
		return errPromCheckpoint
	}
	return nil
}
