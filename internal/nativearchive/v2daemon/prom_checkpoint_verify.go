package v2daemon

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/v2root"
)

// PrometheusCheckpointReport identifies the verified frontier and any
// journal groups beyond it that still need replay.
type PrometheusCheckpointReport struct {
	Through           uint64 `json:"through"`
	JournalRetired    uint64 `json:"journal_retired_through"`
	Seals             int    `json:"seals"`
	TailJournalGroups int    `json:"tail_journal_groups"`
}

// VerifyPrometheusCheckpoint verifies a stopped writable owner without
// changing its files. The canonical parts are checked even when an optional
// query index is missing or damaged.
func VerifyPrometheusCheckpoint(ctx context.Context, path string) (_ PrometheusCheckpointReport, err error) {
	var report PrometheusCheckpointReport
	root, err := os.OpenRoot(path)
	if err != nil {
		return report, err
	}
	defer root.Close()
	lock, err := v2root.AcquireExisting(root, false)
	if err != nil {
		return report, fmt.Errorf("lock Prometheus checkpoint: %w", err)
	}
	defer lock.Close()
	id, err := decodePrometheusID(root.ReadFile("prometheus/owner-id"))
	if err != nil {
		return report, err
	}
	native := filepath.Join(path, "prometheus")
	p := PrometheusStore{
		id: id, journal: filepath.Join(native, "input-log"), parts: filepath.Join(native, "parts"),
		checkpoints: filepath.Join(native, "checkpoints"), archive: promArchive{dir: filepath.Join(native, "archive")},
		reader:    prompart.NewFloatReader(prompart.ReaderOptions{}),
		latest:    promLatest{tokens: make(map[string]uint64), points: make(map[string]promLatestPoint)},
		tenantMax: make(map[string]int64), heads: make(map[string]*promHeadCensus),
		aux: promAuxiliary{tenants: make(map[string]*promAuxTenant), recovering: true},
	}
	defer func() { err = errors.Join(err, p.reader.Close()) }()

	p.retired, err = p.readJournalRetirement()
	if err != nil {
		return report, err
	}
	journal, err := promRecoveryFiles(p.journal, "request", false)
	if err != nil {
		return report, err
	}
	seals, err := promRecoveryFiles(p.parts, "seal", true)
	if err != nil {
		return report, err
	}
	base, err := p.openVerifiedFullCheckpoint(ctx)
	if err != nil {
		return report, err
	}
	if base.Through != 0 {
		for len(journal) != 0 && journal[0].sequence <= base.Through {
			journal = journal[1:]
		}
	}
	if base.Compact {
		p.archive.compactBaseThrough = base.Catalog.Through
		report.Through = p.archive.compactBaseThrough
		seals = afterCompactBase(seals, report.Through)
	}
	if len(seals) == 0 && report.Through == 0 {
		return report, errors.New("no committed Prometheus seals")
	}
	pool := newPromRecoveryPool()
	defer pool.close()
	if err := p.recoverArchives(ctx, pool, seals); err != nil {
		return report, err
	}
	var auxiliary promCheckpointAuxReplay
	defer auxiliary.close()
	var covered int
	foundBase := base.Through == report.Through
	foundRetired := report.Through == p.retired.through
	for _, file := range seals {
		first := report.Through + 1
		seal, err := p.openRecoverySeal(ctx, file, first, false)
		if err != nil {
			return report, err
		}
		var groups int
		switch {
		case file.sequence > base.Through:
			groups, err = p.restoreCheckpoint(ctx, seal, first, file.sequence, journal[covered:], &auxiliary)
		case file.sequence == base.Through:
			if seal.ManifestDigest() != base.manifest {
				err = errPromCheckpoint
			}
			foundBase = true
		}
		if err := errors.Join(err, seal.Close()); err != nil {
			return report, fmt.Errorf("verify Prometheus seal %d: %w", file.sequence, err)
		}
		covered += groups
		report.Through = file.sequence
		foundRetired = foundRetired || report.Through == p.retired.through
	}
	if !foundBase {
		return report, errors.New("Prometheus full checkpoint has no matching seal")
	}
	if p.retired.through != 0 && !foundRetired {
		return report, errors.New("Prometheus journal retirement has no matching seal")
	}
	if covered < len(journal) && journal[covered].sequence != report.Through+1 {
		return report, errors.New("missing initial Prometheus journal tail group")
	}
	report.JournalRetired = p.retired.through
	report.Seals = len(seals)
	report.TailJournalGroups = len(journal) - covered
	return report, nil
}

// The offline verifier checks the cache written by a completed online
// restore. Writable startup always obtains the base from the scoped owner.
func (p *PrometheusStore) openVerifiedFullCheckpoint(ctx context.Context) (promFullCheckpoint, error) {
	f, err := os.Open(filepath.Join(p.checkpoints, promFullCheckpointName))
	if errors.Is(err, os.ErrNotExist) {
		return promFullCheckpoint{}, nil
	}
	if err != nil {
		return promFullCheckpoint{}, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return promFullCheckpoint{}, err
	}
	var scope v2part.Digest
	if _, err := f.ReadAt(scope[:], int64(len(promFullCheckpointMagic))); err != nil {
		return promFullCheckpoint{}, err
	}
	image := &promCheckpointImage{SectionReader: io.NewSectionReader(f, 0, info.Size())}
	base, err := parsePromFullCheckpoint(ctx, image, scope, p.id)
	if err != nil {
		return promFullCheckpoint{}, err
	}
	if base.Through > p.retired.through || base.Through == p.retired.through && base.Link != p.retired.digest {
		return promFullCheckpoint{}, errPromCheckpoint
	}
	in := newPromCheckpointImageInput(base.stateReader())
	capacity := in.uint64()
	if in.err != nil || uint64(int(capacity)) != capacity || int(capacity) < 0 {
		return promFullCheckpoint{}, errPromCheckpoint
	}
	p.aux.capacity = int(capacity)
	p.checkpointRemote = p.retired.through
	if err := p.applyFullCheckpoint(ctx, base); err != nil {
		return promFullCheckpoint{}, err
	}
	return base, nil
}
