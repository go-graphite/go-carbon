package v2daemon

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/klauspost/compress/zstd"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

type promRecoveryFile struct {
	path     string
	sequence uint64
}

func promRecoveryFiles(dir, prefix string, isDir bool) ([]promRecoveryFile, error) {
	var files []promRecoveryFile
	err := promSequenceEntries(dir, prefix, isDir, func(path string, sequence uint64) error {
		files = append(files, promRecoveryFile{path, sequence})
		return nil
	})
	return files, err
}

func (p *PrometheusStore) recover(ctx context.Context) error {
	logger := zapwriter.Logger("prometheus")
	start := time.Now()
	journal, err := promRecoveryFiles(p.journal, "request", false)
	if err != nil {
		return err
	}
	generations, err := promRecoveryFiles(p.parts, "seal", true)
	if err != nil {
		return err
	}
	if err := p.recoverArchives(ctx, generations); err != nil {
		return err
	}
	if err := p.verifyArchivedPublications(ctx); err != nil {
		return err
	}
	p.retired, err = p.readJournalRetirement()
	if err != nil {
		return err
	}
	var retirementIndex int
	if p.retired.through != 0 {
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
	covered, valid, seals, checkpointErr := p.openCheckpoints(ctx, generations, journal)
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
		covered, _, seals, err = p.openCheckpoints(ctx, generations[:valid], journal)
		if err != nil {
			return err
		}
	}
	checkpointTime := time.Since(checkpointStart)
	openStart := time.Now()

	first := uint64(1)
	for i, file := range generations[:valid] {
		p.installRecoveredSeal(file, first, seals[i])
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
		p.retention.reclaims = reclaimPrometheusExpiries(p.retention.reclaims)
		logger.Info("recovered Prometheus owner",
			zap.Uint64("sealed_frontier", frontier), zap.Uint64("sequence", p.sequence),
			zap.Int("checkpoint_groups", covered), zap.Int("replayed_groups", len(journal)-covered),
			zap.Duration("directory_scan", scanTime), zap.Duration("checkpoint_load", checkpointTime),
			zap.Duration("sealed_publish", openTime), zap.Duration("journal_replay", time.Since(replayStart)))
	}
	return err
}

func (p *PrometheusStore) openCheckpoints(ctx context.Context, generations, journal []promRecoveryFile) (_ int, _ int, _ []prompart.FloatSeal, err error) {
	var covered int
	var auxiliary promCheckpointAuxReplay
	defer auxiliary.close()
	var first uint64 = 1
	seals := make([]prompart.FloatSeal, 0, len(generations))
	defer func() {
		if err != nil {
			for _, seal := range seals {
				err = errors.Join(err, seal.Close())
			}
		}
	}()
	for i, file := range generations {
		if p.journalLease != nil {
			if err := p.journalLease.Check(ctx); err != nil {
				return 0, i, nil, err
			}
		}
		if err := ctx.Err(); err != nil {
			return 0, i, nil, err
		}
		view, err := p.openRecoverySeal(ctx, file, first, true)
		if err != nil {
			return 0, i, nil, err
		}
		seals = append(seals, view)
		groups, err := p.restoreCheckpoint(ctx, view, first, file.sequence, journal[covered:], &auxiliary)
		if err != nil {
			return 0, i, nil, err
		}
		covered += groups
		first = file.sequence + 1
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
		records, err := inputlog.ReadRequestSegment(file.path, first)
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
		p.delta.groups = append(p.delta.groups, promCheckpointGroup{first: first, auxiliary: hasAux})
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
