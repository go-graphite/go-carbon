package v2daemon

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

const promRetentionInterval = time.Minute

type promRetention struct {
	pending  chan promRetentionResult
	cancel   context.CancelFunc
	reclaims []promExpiryCleanup
	stage    func(string)
	disabled bool
}

type promExpiryCleanup struct {
	dir, indexes string
	parts        prompart.ExpiredFloatParts
	last         uint64
}

type promRetentionResult struct {
	retired  map[v2part.PartID]struct{}
	seals    map[uint64]bool
	reclaims []promExpiryCleanup
	restart  bool
	err      error
}

func (p *PrometheusStore) startRetention(now time.Time) {
	r := &p.retention
	// Archive builds pin input seals until publication. Neither worker can
	// obsolete the other worker's catalog or hand it already closed parts.
	if r.pending != nil || r.disabled || p.archive.pending != nil || p.archive.disabled {
		return
	}
	lookup := p.limits.BlockRetention()
	if lookup == nil && len(r.reclaims) == 0 {
		return
	}
	reclaims := r.reclaims
	r.reclaims = nil
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	r.pending = make(chan promRetentionResult, 1)
	go func(done chan<- promRetentionResult) {
		done <- p.expirePrometheus(ctx, now, lookup, reclaims)
	}(r.pending)
}

func (p *PrometheusStore) expirePrometheus(ctx context.Context, now time.Time, lookup func(string) time.Duration, reclaims []promExpiryCleanup) (result promRetentionResult) {
	result.reclaims = reclaims
	catalog := p.archive.compact
	if catalog != nil && catalog.cascade {
		if !catalog.cascadeMu.TryLock() {
			return
		}
		defer catalog.cascadeMu.Unlock()
	}
	defer func() {
		if len(result.retired) != 0 {
			result.err = errors.Join(result.err, p.reader.ExpireFloatParts(result.retired))
			if p.retention.stage != nil {
				p.retention.stage("visible")
			}
		}
		result.reclaims = p.reclaimPrometheusExpiries(result.reclaims)
	}()
	if lookup == nil {
		return
	}
	pending, err := p.reader.PlanFloatExpiry(now, lookup)
	if err != nil || len(pending) == 0 {
		result.err = err
		return
	}
	result.retired = make(map[v2part.PartID]struct{})
	result.seals = make(map[uint64]bool)
	for _, gen := range slices.SortedFunc(maps.Keys(pending), func(a, b prompart.FloatGeneration) int {
		return cmp.Compare(a.First, b.First)
	}) {
		if err := ctx.Err(); err != nil {
			result.err = err
			break
		}
		// The native seal is the publisher's outbox. Archive generations
		// already passed this check before local compaction.
		if p.blockPublication != nil && !gen.Archive && gen.Last > p.blockPublication.through.Load() {
			continue
		}
		if p.compactArchivePinned(gen.Last) || gen.Archive && catalog != nil && catalog.replacing {
			continue
		}
		dir, indexes := p.expiryPaths(gen)
		parts := pending[gen]
		expired, uncertain, err := prompart.CommitFloatExpiry(dir, p.id, gen, parts, p.retention.stage)
		if err != nil {
			result.restart = uncertain
			result.err = fmt.Errorf("commit expiry at generation %d: %w", gen.Last, err)
			break
		}
		for _, part := range parts {
			result.retired[part.ID] = struct{}{}
		}
		if !gen.Archive {
			result.seals[gen.Last] = true
		}
		result.reclaims = append(result.reclaims, promExpiryCleanup{dir, indexes, expired, gen.Last})
	}
	return
}

func (p *PrometheusStore) expiryPaths(generation prompart.FloatGeneration) (dir, indexes string) {
	if generation.Archive {
		if path := p.archive.replacementPaths[generation]; path != "" {
			return path, ""
		}
		return filepath.Join(p.archive.dir, promSequence("archive", generation.Last)), ""
	}
	return filepath.Join(p.parts, promSequence("seal", generation.Last)), p.checkpointDir(generation.Last)
}

func (p *PrometheusStore) finishRetention(result promRetentionResult) {
	r := &p.retention
	r.cancel()
	r.pending, r.cancel = nil, nil
	r.reclaims, r.disabled = result.reclaims, result.restart
	if result.restart {
		p.archive.disabled = true
	}
	for i := range p.archive.recent {
		input := &p.archive.recent[i]
		if result.seals[input.file.sequence] {
			input.view = input.view.WithoutExpiredFloatParts(result.retired)
		}
	}
	logger := zapwriter.Logger("prometheus")
	if result.err != nil && !errors.Is(result.err, context.Canceled) {
		logger.Warn("expire Prometheus parts", zap.Error(result.err), zap.Bool("restart_required", result.restart))
	}
	if len(result.retired) != 0 {
		logger.Info("expired Prometheus parts", zap.Int("parts", len(result.retired)))
	}
}

func (p *PrometheusStore) recoverExpiry(seal prompart.FloatSeal, last uint64, dir, indexes string) {
	if parts := seal.ExpiredParts(); !parts.Empty() {
		p.retention.reclaims = append(p.retention.reclaims, promExpiryCleanup{dir, indexes, parts, last})
	}
}

func (p *PrometheusStore) reclaimPrometheusExpiries(reclaims []promExpiryCleanup) []promExpiryCleanup {
	return slices.DeleteFunc(reclaims, func(cleanup promExpiryCleanup) bool {
		if p.compactArchivePinned(cleanup.last) {
			return false
		}
		if err := cleanup.parts.Reclaim(cleanup.dir, cleanup.indexes); err != nil {
			zapwriter.Logger("prometheus").Warn("reclaim expired Prometheus part", zap.String("generation", cleanup.dir), zap.Error(err))
			return false
		}
		return true
	})
}
