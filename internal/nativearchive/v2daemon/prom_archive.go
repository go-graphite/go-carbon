package v2daemon

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

// PrometheusArchivePolicy enables local compaction of immutable writable
// generations. A nil policy leaves maintenance disabled.
type PrometheusArchivePolicy struct {
	Interval time.Duration
	MinAge   time.Duration

	stage func(string)
	now   func() time.Time
}

type promArchiveInput struct {
	file  promRecoveryFile
	first uint64
	view  prompart.FloatSeal
}

type promArchiveResult struct {
	view      prompart.FloatSeal
	inputs    []promArchiveInput
	committed bool
	elapsed   time.Duration
	err       error
}

const (
	promArchiveBatchInputs = 8
	promArchiveTickInputs  = 1792
	promArchiveTickBytes   = 32 << 30
	promArchiveTickTime    = 8 * time.Minute
)

type promArchiveWindow struct {
	deadline  time.Time
	cutoff    int64
	remaining int
	bytes     uint64
}

type promArchive struct {
	dir      string
	policy   *PrometheusArchivePolicy
	compact  *promCompactCatalog
	recent   []promArchiveInput
	through  uint64
	pending  chan promArchiveResult
	cancel   context.CancelFunc
	disabled bool
	format   bool
	window   promArchiveWindow

	compactBaseThrough     uint64                              // The pinned owner boundary omits earlier loose seals.
	compactRestoredThrough uint64                              // The latest downloaded compact archive boundary.
	compactFiles           []promRecoveryFile                  // Exact catalog inventory selected at recovery.
	replacementPaths       map[prompart.FloatGeneration]string // Keyed local generations recovered from the catalog.
	compactRetained        map[uint64]struct{}                 // Local paths to preserve after an omission.
	compactTail            map[uint64]struct{}                 // Authoritative loose tail in that same recovery.
}

func (a *promArchive) identityPath(id prompart.CompactArchiveIdentity) string {
	return filepath.Join(filepath.Dir(a.dir), "archive-identities", fmt.Sprintf("%020d-%020d-%x", id.First, id.Last, id.Manifest))
}

func (p *PrometheusStore) recoverArchives(ctx context.Context, pool *promRecoveryPool, generations []promRecoveryFile) error {
	files, err := promRecoveryFiles(p.archive.dir, "archive", true)
	if errors.Is(err, os.ErrNotExist) && p.archive.compact == nil && p.archive.compactBaseThrough == 0 {
		return nil
	}
	if err != nil {
		return err
	}
	through := p.archive.compactBaseThrough
	if catalog := p.archive.compact; catalog != nil {
		through = catalog.through.Load()
	}
	if p.archive.compactRestoredThrough != 0 {
		visible := p.archive.compactFiles
		for _, file := range files {
			if p.archive.compactRetained != nil {
				if _, keep := p.archive.compactRetained[file.sequence]; !keep {
					if err := prompart.QuarantineCompactCache(file.path); err != nil {
						return err
					}
				}
			} else if file.sequence > p.archive.compactRestoredThrough {
				visible = append(visible, file)
			}
		}
		files = visible
		p.archive.compactFiles = nil
	}
	if p.archive.compactRetained == nil && through != 0 && !slices.ContainsFunc(files, func(file promRecoveryFile) bool {
		return file.sequence == through
	}) {
		return fmt.Errorf("Prometheus compact catalog frontier %d has no matching local archive", through)
	}
	p.archive.format = true
	var next int
	for i, file := range files {
		if file.first == 0 && (p.retainedSealStarts != nil || p.archive.compactRetained != nil) {
			first, err := prompart.LocalFloatGenerationFirst(file.path, p.id, file.sequence, true)
			if err != nil {
				return err
			}
			files[i].first = first
		}
		if file.sequence <= p.archive.compactBaseThrough {
			continue
		}
		for next < len(generations) && generations[next].sequence < file.sequence {
			next++
		}
		if next == len(generations) || generations[next].sequence != file.sequence {
			return fmt.Errorf("archive %d has no matching Prometheus seal frontier", file.sequence)
		}
		next++
	}
	_, err = pool.recoverViews(files, pool.lanes, func(view *promRecoveryView) {
		view.seal, view.err = prompart.OpenFloatArchive(ctx, view.file.path, p.id, view.first, view.file.sequence, p.indexed)
		if view.err != nil {
			view.err = fmt.Errorf("recover Prometheus archive %d: %w", view.file.sequence, view.err)
		}
	}, func(view *promRecoveryView) error {
		if err := p.reader.InstallFloatArchive(view.seal, 0); err != nil {
			return err
		}
		p.recoverExpiry(view.seal, view.file.sequence, view.file.path, "")
		p.archive.through = view.file.sequence
		return nil
	})
	if err == nil && p.archive.compactRetained != nil {
		p.archive.through = through // The last covered archive can itself be omitted.
	}
	return err
}

func (p *PrometheusStore) installRecoveredSeal(file promRecoveryFile, first uint64, view prompart.FloatSeal) {
	if file.sequence <= p.archive.through {
		return
	}
	p.reader.InstallFloatSeal(view, 0)
	p.recoverExpiry(view, file.sequence, file.path, p.checkpointDir(file.sequence))
	if p.archive.policy != nil {
		p.archive.recent = append(p.archive.recent, promArchiveInput{file, first, view})
	}
}

func (p *PrometheusStore) openRecoverySeal(ctx context.Context, file promRecoveryFile, first uint64, checkpoint bool) (prompart.FloatSeal, error) {
	if file.sequence <= p.archive.through {
		return prompart.OpenRetiredFloatSeal(file.path, p.id, first, file.sequence)
	}
	if p.blockPublication != nil && file.sequence <= p.checkpointRemote {
		if seal, remote, err := p.blockPublication.publisher.OpenCachedIntakeSeal(ctx, file.path, p.id, first, file.sequence, p.indexed); remote || err != nil {
			return seal, err
		}
	}
	var seal prompart.FloatSeal
	var err error
	if checkpoint {
		open := prompart.OpenCheckpointFloatSeal
		if p.compactLocalCheckpoints() || p.writerCache != nil {
			open = prompart.OpenCompactCheckpointFloatSeal
		}
		seal, err = open(ctx, file.path, p.checkpointDir(file.sequence), p.id, first, file.sequence, p.indexed)
		// Once the journal is retired, open the canonical seal if an
		// optional index could not be pinned.
	}
	if !checkpoint || (err != nil && file.sequence <= p.retired.through) {
		seal, err = prompart.OpenFloatSeal(ctx, file.path, p.id, first, file.sequence, p.indexed)
	}
	if err != nil {
		return seal, err
	}
	coveredByCatalog := p.fullCheckpoint != nil && file.sequence < p.fullCheckpoint.FirstLoose
	if p.blockPublication != nil && !coveredByCatalog && !seal.ExpiredParts().Empty() {
		if err := p.blockPublication.publisher.VerifySealCommit(ctx, p.id, file.sequence, seal.ManifestDigest()); err != nil {
			return prompart.FloatSeal{}, errors.Join(fmt.Errorf("verify expired Prometheus seal publication: %w", err), seal.Close())
		}
	}
	return seal, nil
}

func (p *PrometheusStore) pruneRecoveredArchives(generations []promRecoveryFile) {
	if p.writerCache != nil {
		return // The publication worker owns native payload retirement.
	}
	first := p.archive.compactBaseThrough + 1
	for _, file := range generations {
		if file.sequence > p.archive.through || p.compactArchivePinned(file.sequence) {
			break
		}
		p.retireArchiveInput(promArchiveInput{file: file, first: file.start(first)})
		first = file.sequence + 1
	}
}

func (p *PrometheusStore) retireArchiveInput(input promArchiveInput) {
	err := prompart.RetireFloatSeal(input.file.path, p.checkpointDir(input.file.sequence), p.id, input.first, input.file.sequence)
	if err != nil {
		zapwriter.Logger("prometheus").Warn("retire archived Prometheus seal", zap.Uint64("last", input.file.sequence), zap.Error(err))
	}
}

func (p *PrometheusStore) startArchive(now time.Time) {
	a := &p.archive
	if a.disabled || a.pending != nil {
		return
	}
	if a.policy.now != nil {
		now = a.policy.now()
	}
	a.window = promArchiveWindow{
		deadline:  time.Now().Add(min(promArchiveTickTime, max(time.Second, a.policy.Interval))),
		cutoff:    now.Add(-a.policy.MinAge).UnixMilli(),
		remaining: promArchiveTickInputs,
		bytes:     promArchiveTickBytes,
	}
	p.continueArchive()
}

// Select adjacent input generations so replacement preserves their priority
// relative to the live head and every seal outside the transaction. Only the
// owner starts another build after installing the preceding result.
func (p *PrometheusStore) continueArchive() {
	a := &p.archive
	w := &a.window
	if a.disabled || a.pending != nil || p.retention.pending != nil || w.remaining < 2 || w.bytes == 0 || !time.Now().Before(w.deadline) {
		return
	}
	var n int
	var size uint64
	for n < min(len(a.recent), promArchiveBatchInputs) && a.recent[n].view.ArchiveEligible(w.cutoff) {
		if publication := p.blockPublication; publication != nil {
			last := a.recent[n].file.sequence
			if last > publication.through.Load() || p.checkpointPrefix != "" && last > publication.checkpoint.Load() {
				break
			}
		}
		size += a.recent[n].view.ArchiveInputBytes()
		n++
	}
	// Retain the existing transaction boundaries, including one large
	// transaction at the head of the queue. Charge it the whole byte budget.
	if n < 2 || n > w.remaining || w.remaining != promArchiveTickInputs && size > w.bytes {
		w.remaining = 0
		return
	}
	w.remaining -= n
	w.bytes -= min(w.bytes, size)
	inputs := a.recent[:n:n]
	var views []prompart.FloatSeal
	if p.writerCache == nil {
		views = make([]prompart.FloatSeal, n)
		for i, input := range inputs {
			views[i] = input.view
		}
	}
	first, last := inputs[0].first, inputs[n-1].file.sequence
	dir := filepath.Join(a.dir, promSequence("archive", last))
	ctx, cancel := context.WithDeadline(context.Background(), w.deadline)
	a.cancel = cancel
	a.pending = make(chan promArchiveResult, 1)
	go func(done chan<- promArchiveResult) {
		start := time.Now()
		var view prompart.FloatSeal
		var committed bool
		var err error
		switch {
		case p.writerCache != nil:
			view, committed, err = p.buildCachedArchive(ctx, dir, inputs)
		case a.compact == nil:
			view, committed, err = prompart.PublishFloatArchive(ctx, dir, p.id, first, last, views, p.indexed, a.policy.stage)
		default:
			ends := make([]uint64, len(inputs))
			for i, input := range inputs {
				ends[i] = input.file.sequence
			}
			view, committed, err = prompart.PublishVerifiedFloatArchive(ctx, dir, p.id, first, last, views, ends, p.indexed, a.policy.stage)
		}
		done <- promArchiveResult{view, inputs, committed, time.Since(start), err}
	}(a.pending)
}

func (p *PrometheusStore) cachedArchiveInputsDir() string {
	return filepath.Join(filepath.Dir(p.archive.dir), ".compact-inputs")
}

// Stage one batch independently of the reader inventory. Native files are
// pinned by links and evicted inputs are restored from their committed pins.
// Once the verified archive is durable, catalog retries need only its files.
func (p *PrometheusStore) buildCachedArchive(ctx context.Context, dir string, inputs []promArchiveInput) (archive prompart.FloatSeal, committed bool, err error) {
	if catalog := p.archive.compact; catalog.managed && inputs[0].first <= catalog.through.Load() {
		return archive, false, prompart.ErrS3CatalogCoverage
	}
	stage := p.cachedArchiveInputsDir()
	if err := os.RemoveAll(stage); err != nil {
		return archive, false, err
	}
	if err := os.Mkdir(stage, 0700); err != nil {
		return archive, false, err
	}
	views := make([]prompart.FloatSeal, 0, len(inputs))
	defer func() {
		for _, view := range views {
			err = errors.Join(err, view.Close())
		}
		err = errors.Join(err, os.RemoveAll(stage))
		if err != nil {
			err = errors.Join(err, archive.Close())
			archive = prompart.FloatSeal{}
		}
	}()
	ends := make([]uint64, 0, len(inputs))
	pub := p.blockPublication.publisher
	for _, input := range inputs {
		last := input.file.sequence
		if !input.view.ExpiredParts().Empty() {
			return archive, false, fmt.Errorf("cannot verify a Prometheus archive with expired input seal %d", last)
		}
		seal := filepath.Join(stage, promSequence("seal", last))
		pin := input.view.ManifestDigest()
		staged, err := prompart.StageCachedIntakeSeal(ctx, input.file.path, seal, p.id, input.first, last, pin)
		if err != nil {
			return archive, false, fmt.Errorf("stage Prometheus compact input %d: %w", last, err)
		}
		if !staged {
			if err := pub.RestorePinnedIntakeSeal(ctx, seal, p.id, input.first, last, pin); err != nil {
				return archive, false, fmt.Errorf("restore Prometheus compact input %d: %w", last, err)
			}
		}
		// Defer query-index construction. The merge streams the verified
		// canonical files in the staged seal.
		view, err := prompart.OpenCompactCheckpointFloatSeal(ctx, seal, filepath.Join(stage, "indexes"), p.id, input.first, last, false)
		if err != nil {
			return archive, false, err
		}
		if view.ManifestDigest() != pin {
			return archive, false, errors.Join(prompart.ErrS3Corrupt, view.Close())
		}
		views = append(views, view)
		ends = append(ends, last)
	}
	return prompart.PublishVerifiedFloatArchive(ctx, dir, p.id, inputs[0].first, ends[len(ends)-1], views, ends, p.indexed, p.archive.policy.stage)
}

func (p *PrometheusStore) finishArchive(result promArchiveResult) {
	a := &p.archive
	a.cancel()
	a.pending, a.cancel = nil, nil
	logger := zapwriter.Logger("prometheus")
	if result.err != nil {
		a.window.remaining = 0
		// If rename won but directory sync failed, leave the original
		// inventory live and let startup reconcile the uncertain commit.
		a.disabled = result.committed
		if !errors.Is(result.err, context.Canceled) && !errors.Is(result.err, context.DeadlineExceeded) {
			logger.Warn("publish Prometheus archive", zap.Error(result.err), zap.Bool("committed", result.committed))
		}
		return
	}
	var blocks int
	for _, input := range result.inputs {
		blocks += input.view.BlockCount()
	}
	if err := p.reader.InstallFloatArchive(result.view, blocks); err != nil {
		logger.Warn("close archived Prometheus inputs", zap.Error(err))
	}
	a.through = result.inputs[len(result.inputs)-1].file.sequence
	if a.compact != nil {
		p.noteCompactArchive(a.through)
	} else {
		for _, input := range result.inputs {
			p.retireArchiveInput(input)
		}
	}
	clear(a.recent[:len(result.inputs)])
	a.recent = a.recent[len(result.inputs):]
	logger.Info("published Prometheus archive", zap.Uint64("through", a.through), zap.Int("seals", len(result.inputs)), zap.Duration("build", result.elapsed))
}
