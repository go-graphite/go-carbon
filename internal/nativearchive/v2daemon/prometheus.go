package v2daemon

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/v2root"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

const promPendingBytes = 128 << 20

type PrometheusConfig struct {
	Metrics               *prommetrics.Owner
	Path                  string
	SealInterval          time.Duration
	SealMaxRows           int
	OutOfOrderWindow      time.Duration
	Reader                prompart.ReaderOptions
	MaxExemplars          int
	Archive               *PrometheusArchivePolicy
	JournalS3             *prompart.IntakeJournalConfig
	RulerGenerations      bool
	rulerNow              func() time.Time
	BlockS3               *prompart.S3BlockUploadConfig
	RetireJournal         bool
	RemoteRetention       prompart.S3RetentionMode
	RemoteRetentionWindow time.Duration
	CompactCatalogPrefix  string
	RequireManagedCompact bool
	CompactCascade        bool
	CompactMirror         *prompart.S3ReadConfig
	CompactStock          *prompart.IntakeStockBudget
	CompactExpiryWindow   time.Duration
	Cutover               map[string]int64 // Lower inclusive write bound for mounted tenants.
	Limits                *prom.WriteLimitPolicy
	ActivityTimeout       time.Duration
	checkpointStage       func(string)
	retentionStage        func(string)
	waitCatalogFence      func(context.Context, time.Duration) error
	reclaim               *promRemoteReclaim
	blockPublishInterval  time.Duration
	compactRetryDelay     time.Duration

	CompactDataStorageClass           types.StorageClass
	WriterSealCacheBytes              int64
	IntakeCheckpointPrefix            string
	IntakeCheckpointIncrementalWrites bool
}

type promRequest struct {
	tenant         string
	batch          []prom.WriteSeries
	aux            publicprom.AuxiliaryBatch
	arrival        int64
	now            time.Time
	ingested       int
	visibleArrival time.Time
	rule           bool
	otlp           bool
	head           []byte
	ruler          *promRulerReceipt
}

type promWrite struct {
	promRequest
	result      chan promWriteResult
	speculative *promJournalSpeculation
}

type promWriteResult struct {
	rejected, err error
}

type promSealResult struct {
	seal       prompart.FloatSeal
	last       uint64
	checkpoint v2part.Digest
	retired    promJournalRetirement
	err        error
}

// PrometheusStore owns the local remote-write journal and native parts. Its
// commit loop serializes admission, request offsets and head publication.
type PrometheusStore struct {
	metrics            *prommetrics.Owner
	reader             *prompart.Reader
	uploads            *prompart.UploadedBlocks
	blockPublication   *promBlockPublication
	indexed            bool
	root               *os.File
	id                 v2part.PartID
	journal            string
	parts              string
	checkpoints        string
	archive            promArchive
	retention          promRetention
	cutover            map[string]int64
	encoder            promJournalEncoder
	journalEncoders    chan *promJournalEncoder
	writer             inputlog.RequestGroupWriter
	journalLease       *prompart.IntakeJournalLease
	journalGroupWindow time.Duration
	pipelineJournal    bool
	journalGroupBytes  int
	archivePending     *promJournalCommit
	writes             chan promWrite
	stop               chan struct{}
	done               chan struct{}
	closed             sync.Once
	err                error

	rulerEnabled     bool
	rulerNow         func() time.Time
	rulerGenerations map[promRulerGroup]*promRulerGeneration

	sequence, sealed uint64
	latest           promLatest
	cardinality      promCardinalityIndex
	auxMu            sync.RWMutex
	aux              promAuxiliary
	tenantMax        map[string]int64
	heads            map[string]*promHeadCensus
	limits           *prom.WriteLimitPolicy
	limitSnapshot    *prom.WriteLimitSnapshot
	seriesLimits     map[string]*promSeriesLimitIndex
	rateBuckets      map[string]prom.WriteBucket
	ingesterID       string
	activityTimeout  time.Duration
	rates            map[string]promTenantIngestionRates
	rateStart        time.Time
	accountingMu     sync.RWMutex // Admission and publication share a committed view.
	accountingFailed bool
	delta            promCheckpointDelta
	checkpointChain  v2part.Digest
	retireJournal    bool
	checkpointStage  func(string)
	retired          promJournalRetirement
	window           time.Duration
	interval         time.Duration
	maxRows          int
	pending          map[string][]prom.WriteSeries
	rows, bytes      int
	pendingBlocks    int
	sealing          chan promSealResult

	portableCheckpoint          bool
	checkpointPrefix            string
	checkpointScope             v2part.Digest
	checkpointIncrementalWrites bool
	checkpointRemote            uint64
	writerCache                 *promWriterCache
	remoteCheckpoints           map[uint64]promRemoteCheckpoint
	recoveryCheckpointCodec     prompart.IntakeCheckpointCodec
	fullCheckpoint              *promFullCheckpoint
	retainedSealStarts          map[uint64]uint64 // Recovery only, when the pinned catalog can have holes.
	recoveryArchivedThrough     uint64
	remoteRetention             prompart.S3RetentionMode
	reclaim                     *prompart.IntakeReclaimer
	catalogExpiry               *prompart.IntakeReclaimer
	remoteRetentionWindow       time.Duration
	copyCompact                 bool
}

// OpenPrometheusStore replays the journal under the exclusive native root
// lock before the caller can start its listener.
func OpenPrometheusStore(ctx context.Context, cfg PrometheusConfig) (*PrometheusStore, error) {
	p, err := openPrometheusStore(ctx, cfg)
	delay := prompart.CatalogFenceWait(err)
	if delay == 0 {
		return p, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// The failed attempt has released its lease and root lock. Reopen with
	// fresh ownership and catalog receipts once the short fence can expire.
	zapwriter.Logger("prometheus").Info("waiting for Prometheus catalog retention fence", zap.Duration("wait", delay))
	wait := cfg.waitCatalogFence
	if wait == nil {
		wait = waitPrometheusCatalogFence
	}
	if err := wait(ctx, delay); err != nil {
		return nil, err
	}
	return openPrometheusStore(ctx, cfg)
}

func waitPrometheusCatalogFence(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
	return ctx.Err()
}

func openPrometheusStore(ctx context.Context, cfg PrometheusConfig) (_ *PrometheusStore, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(cfg.Path) || cfg.OutOfOrderWindow < 0 || cfg.SealInterval < 0 || cfg.SealMaxRows < 0 || cfg.MaxExemplars < 0 || cfg.ActivityTimeout < 0 {
		return nil, errors.New("invalid writable Prometheus owner configuration")
	}
	if err := cfg.ValidateCompactCatalog(); err != nil {
		return nil, err
	}
	if err := cfg.ValidateWriterSealCache(); err != nil {
		return nil, err
	}
	if cfg.Archive != nil && (cfg.Archive.Interval <= 0 || cfg.Archive.MinAge < 0) || len(cfg.Cutover) != 0 && cfg.Archive == nil {
		return nil, errors.New("invalid writable Prometheus archive policy")
	}
	if cfg.JournalS3 != nil {
		if err := cfg.JournalS3.Validate(); err != nil {
			return nil, err
		}
	}
	if cfg.BlockS3 != nil {
		if err := cfg.BlockS3.Validate(cfg.Reader); err != nil {
			return nil, err
		}
	}
	if cfg.IntakeCheckpointIncrementalWrites && cfg.IntakeCheckpointPrefix == "" {
		return nil, errors.New("incremental Prometheus checkpoint writes require an S3 intake checkpoint prefix")
	}
	if err := prompart.ValidateIntakeCheckpoint(cfg.IntakeCheckpointPrefix, cfg.JournalS3, cfg.BlockS3); err != nil {
		return nil, err
	}
	if err := cfg.RemoteRetention.Validate(cfg.IntakeCheckpointPrefix); err != nil {
		return nil, err
	}
	var catalogPrefix string
	if cfg.BlockS3 != nil {
		catalogPrefix = cfg.BlockS3.CatalogPrefix
	}
	if !cfg.managedCompactReclaim() {
		if err := prompart.ValidateCatalogExpiry(cfg.RemoteRetention, catalogPrefix, cfg.RemoteRetentionWindow); err != nil {
			return nil, err
		}
	}
	if cfg.reclaim != nil && cfg.IntakeCheckpointPrefix == "" {
		return nil, errors.New("S3 proof reclamation requires an intake checkpoint")
	}
	if err := cfg.Reader.Validate(); err != nil {
		return nil, err
	}
	if err := os.Mkdir(cfg.Path, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	lock, err := v2root.Acquire(cfg.Path)
	if err != nil {
		return nil, fmt.Errorf("lock writable Prometheus owner: %w", err)
	}
	p := &PrometheusStore{
		metrics: cfg.Metrics,
		reader:  prompart.NewFloatReader(cfg.Reader), indexed: cfg.Reader.BlocksCacheBytes > 0 || cfg.Reader.PostingsCacheBytes > 0,
		root: lock, journal: filepath.Join(cfg.Path, "prometheus", "input-log"), parts: filepath.Join(cfg.Path, "prometheus", "parts"),
		checkpoints:   filepath.Join(cfg.Path, "prometheus", "checkpoints"),
		retireJournal: cfg.RetireJournal, checkpointStage: cfg.checkpointStage,
		rulerEnabled: cfg.RulerGenerations, rulerNow: cfg.rulerNow,
		portableCheckpoint: cfg.RetireJournal || cfg.IntakeCheckpointPrefix != "",
		checkpointPrefix:   cfg.IntakeCheckpointPrefix, checkpointIncrementalWrites: cfg.IntakeCheckpointIncrementalWrites,
		archive:   promArchive{dir: filepath.Join(cfg.Path, "prometheus", "archive")},
		retention: promRetention{stage: cfg.retentionStage}, remoteRetention: cfg.RemoteRetention,
		remoteRetentionWindow: cfg.RemoteRetentionWindow,
		cutover:               maps.Clone(cfg.Cutover),
		latest:                promLatest{tokens: make(map[string]uint64), points: make(map[string]promLatestPoint)},
		tenantMax:             make(map[string]int64),
		heads:                 make(map[string]*promHeadCensus),
		limits:                cfg.Limits, activityTimeout: cfg.ActivityTimeout, rates: make(map[string]promTenantIngestionRates),
		aux:    promAuxiliary{tenants: make(map[string]*promAuxTenant), capacity: cfg.MaxExemplars, recovering: true},
		window: cfg.OutOfOrderWindow, interval: cfg.SealInterval, maxRows: cfg.SealMaxRows,
		writes: make(chan promWrite), stop: make(chan struct{}), done: make(chan struct{}),
	}
	defer func() {
		if err != nil {
			if p.fullCheckpoint != nil {
				p.fullCheckpoint.image.close()
			}
			if p.journalLease != nil {
				err = errors.Join(err, p.journalLease.Close())
			}
			if p.encoder.zstd != nil {
				p.encoder.zstd.Close()
			}
			err = errors.Join(err, p.reader.Close(), v2root.Release(lock))
		}
	}()
	for _, path := range []string{filepath.Join(cfg.Path, "restart.json"), filepath.Join(cfg.Path, v2root.NativeCatalogDir),
		prompart.ImportedRoot(cfg.Path)} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			if err == nil {
				err = fmt.Errorf("writable Prometheus owner requires a dedicated root, found %q", path)
			}
			return nil, err
		}
	}
	p.ingesterID, _ = os.Hostname()
	if p.activityTimeout == 0 {
		p.activityTimeout = defaultPromActivityTimeout
	}
	if p.interval == 0 {
		p.interval = 10 * time.Second
	}
	if p.maxRows == 0 {
		p.maxRows = 128 << 10
	}
	for _, path := range []string{p.journal, p.parts, p.checkpoints} {
		if err := os.MkdirAll(path, 0700); err != nil {
			return nil, err
		}
	}
	if cfg.Archive != nil {
		policy := *cfg.Archive
		p.archive.policy = &policy
		if err := os.MkdirAll(p.archive.dir, 0700); err != nil {
			return nil, err
		}
		if err := syncPrometheusDir(p.archive.dir); err != nil {
			return nil, err
		}
	}
	native := filepath.Dir(p.journal)
	bootstrap := false
	if p.checkpointPrefix == "" {
		p.id, err = openPrometheusID(native)
	} else {
		p.id, err = decodePrometheusID(os.ReadFile(filepath.Join(native, "owner-id")))
		if errors.Is(err, os.ErrNotExist) {
			bootstrap, err = true, nil
		}
	}
	if err != nil {
		return nil, err
	}
	for _, path := range []string{p.journal, p.parts, p.checkpoints, filepath.Dir(p.journal), cfg.Path, filepath.Dir(cfg.Path)} {
		if err := syncPrometheusDir(path); err != nil {
			return nil, err
		}
	}
	p.encoder.zstd, err = newPromJournalZstd()
	if err != nil {
		return nil, err
	}
	p.journalEncoders = make(chan *promJournalEncoder, promJournalSpeculativeEncoders)
	for range cap(p.journalEncoders) {
		encoder, err := newPromJournalZstd()
		if err != nil {
			return nil, err
		}
		p.journalEncoders <- &promJournalEncoder{zstd: encoder}
	}
	var blockPrefix string
	if cfg.BlockS3 != nil {
		blockPrefix = cfg.BlockS3.Read.BlockUploadsPrefix
	}
	journal := cfg.JournalS3
	if cfg.managedCompactReclaim() {
		existing := *journal
		existing.RequireExisting = true
		journal = &existing
	}
	if err := p.openJournalArchive(ctx, journal, blockPrefix); err != nil {
		return nil, err
	}
	if err := p.openBlockPublication(cfg); err != nil {
		return nil, err
	}
	if cfg.RemoteRetention == prompart.S3RetentionReclaim && cfg.RemoteRetentionWindow > 0 {
		p.catalogExpiry, err = p.blockPublication.publisher.EnableCatalogExpiry(ctx, catalogPrefix, p.journalLease)
		if err != nil {
			return nil, err
		}
	}
	if cfg.WriterSealCacheBytes > 0 && cfg.CompactCatalogPrefix == "" {
		archives, err := promCommittedFiles(p.archive.dir, "archive")
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		if len(archives) != 0 {
			return nil, errors.New("Prometheus writer seal cache cannot open existing local archives")
		}
	}
	if cfg.WriterSealCacheBytes > 0 {
		p.writerCache = &promWriterCache{budget: uint64(cfg.WriterSealCacheBytes)}
		if cfg.CompactCatalogPrefix != "" {
			if err := os.RemoveAll(p.cachedArchiveInputsDir()); err != nil {
				return nil, err
			}
		}
	}
	switch {
	case cfg.managedCompactReclaim():
		if err := p.openManagedCompactRetention(ctx, cfg); err != nil {
			return nil, err
		}
	case cfg.reclaim != nil && cfg.CompactCatalogPrefix != "":
		p.reclaim, err = p.journalLease.EnableCompactIntakeReclaim(ctx, p.blockPublication.publisher,
			cfg.CompactCatalogPrefix, p.checkpointPrefix, p.checkpointScope, cfg.reclaim.budget, cfg.reclaim.destination)
		if err != nil {
			return nil, err
		}
		if cfg.reclaim.destination != nil {
			p.remoteRetentionWindow = cfg.reclaim.expiryWindow
			p.catalogExpiry, err = p.reclaim.EnableCompactCatalogExpiry(ctx)
			if err != nil {
				return nil, err
			}
		}
	case cfg.reclaim != nil:
		outbox := p.blockPublication
		guard := cfg.reclaim.guard
		if outbox.catalog != nil {
			guard, err = outbox.publisher.CatalogRetentionGuard(outbox.catalog.prefix, p.journalLease, cfg.reclaim.destination)
			if err != nil {
				return nil, err
			}
		}
		var sealCatalog string
		if cfg.reclaim.seals {
			if outbox.catalog == nil {
				return nil, errors.New("Prometheus seal retirement requires a managed catalog")
			}
			outbox.catalog.retireSeals = true
			sealCatalog = outbox.catalog.prefix
		}
		p.reclaim, err = p.journalLease.EnableIntakeReclaim(ctx, outbox.publisher,
			p.checkpointPrefix, p.checkpointScope, cfg.reclaim.budget, guard, sealCatalog)
		if err != nil {
			return nil, err
		}
	}
	if cfg.CompactCascade {
		p.reclaim.UseFinalCompactMirror()
	}
	if err := p.openCompactCatalog(ctx, cfg.CompactCatalogPrefix, cfg.RequireManagedCompact || cfg.reclaim != nil && cfg.CompactCatalogPrefix != "", cfg.CompactCascade); err != nil {
		return nil, err
	}
	requireExisting := journal != nil && journal.RequireExisting
	recoveryErr := p.restoreOwner(ctx, bootstrap, requireExisting)
	p.recoveryCheckpointCodec.Close()
	p.recoveryCheckpointCodec = prompart.IntakeCheckpointCodec{}
	p.remoteCheckpoints = nil
	if err := recoveryErr; err != nil {
		return nil, err
	}
	if p.fullCheckpoint != nil {
		if err := installVerifiedCheckpoint(filepath.Join(p.checkpoints, promFullCheckpointName), p.fullCheckpoint.image.SectionReader); err != nil {
			return nil, err
		}
		p.fullCheckpoint.image.close()
		p.fullCheckpoint = nil
		p.retainedSealStarts = nil
	}
	if p.checkpointPrefix != "" {
		if err := p.journalLease.RecoverJournalFrontier(ctx, p.sequence); err != nil {
			return nil, err
		}
	}
	if bootstrap {
		if err := writePrometheusID(native, p.id); err != nil {
			return nil, err
		}
		if err := syncPrometheusDir(native); err != nil {
			return nil, err
		}
	}
	for tenant := range p.tenantMax {
		p.headCensus(tenant)
	}
	for _, head := range p.heads {
		head.invalidateResident()
	}
	p.uploads, err = prompart.OpenUploadedBlocks(ctx, cfg.Path, p.reader, p.indexed)
	if err != nil {
		return nil, err
	}
	if p.blockPublication != nil {
		if err := p.uploads.EnableS3(ctx, p.blockPublication.publisher); err != nil {
			return nil, fmt.Errorf("open Prometheus block publications: %w", err)
		}
	}
	if p.journalLease != nil {
		if err := p.journalLease.Check(ctx); err != nil {
			return nil, err
		}
	}
	p.aux.recovering = false
	// Mimir rebuilds quota-managed metadata from subsequent writes.
	for tenant, auxiliary := range p.aux.tenants {
		limits := p.limits.Snapshot().ForTenant(tenant)
		if limits != nil && (limits.MaxMetadataPerUser > 0 || limits.MaxMetadataPerMetric > 0 || limits.MaxMetadataLength != nil) {
			auxiliary.metadata = nil
			auxiliary.bytes = 0
		}
	}
	for tenant, cutover := range p.cutover {
		if p.reader.HasSamplesBefore(tenant, cutover) {
			return nil, fmt.Errorf("Prometheus cutover %d masks acknowledged samples for tenant %q", cutover, tenant)
		}
	}
	p.rateStart = time.Now()
	for tenant := range p.heads {
		p.rates[tenant] = promTenantIngestionRates{}
	}
	manualRetention := cfg.reclaim != nil && cfg.reclaim.manual
	p.startBlockPublication(manualRetention, cfg.blockPublishInterval, cfg.compactRetryDelay)
	if cfg.RemoteRetention.Enabled() && !manualRetention {
		p.startRemoteRetention()
	}
	go p.run()
	return p, nil
}

func openPrometheusID(dir string) (id v2part.PartID, err error) {
	raw, err := os.ReadFile(filepath.Join(dir, "owner-id"))
	if errors.Is(err, os.ErrNotExist) {
		if _, err := rand.Read(id[:]); err != nil {
			return id, err
		}
		return id, writePrometheusID(dir, id)
	}
	return decodePrometheusID(raw, err)
}

func writePrometheusID(dir string, id v2part.PartID) error {
	// No journal groups can be appended until the final ID is durable.
	name := filepath.Join(dir, "owner-id")
	temp := name + ".tmp"
	if err := os.Remove(temp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err = f.Write(id[:]); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(temp, name)
}

func decodePrometheusID(raw []byte, err error) (id v2part.PartID, _ error) {
	if err != nil {
		return id, err
	}
	if len(raw) != len(id) {
		return id, errors.New("invalid Prometheus owner ID")
	}
	copy(id[:], raw)
	if id == (v2part.PartID{}) {
		return id, errors.New("invalid Prometheus owner ID")
	}
	return id, nil
}

func syncPrometheusDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func promSequence(prefix string, n uint64) string { return fmt.Sprintf("%s-%020d", prefix, n) }

// promSequenceEntries visits committed journal, seal or archive entries in
// sequence order. Recovery runs before any writer starts, so it removes the
// staging leftovers of an earlier process and syncs the directory. A running
// owner lists without recovering: its workers can still own staging entries.
func promSequenceEntries(dir, prefix string, isDir, recovering bool, visit func(string, uint64) error) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name, temporary := strings.CutSuffix(entry.Name(), ".tmp")
		text, ok := strings.CutPrefix(name, prefix+"-")
		sequence, err := strconv.ParseUint(text, 10, 64)
		proofSuffix, proof := strings.CutPrefix(entry.Name(), ".compact-proof-")
		switch {
		case prefix == "archive" && isDir && entry.IsDir() && proof &&
			proofSuffix != "" && strings.Trim(proofSuffix, "0123456789") == "":
			// A compact proof rebuild stages seals beside the archives.
			temporary = true
		case !ok || err != nil || sequence == 0 || name != promSequence(prefix, sequence) || entry.IsDir() != isDir ||
			!isDir && !entry.Type().IsRegular():
			return fmt.Errorf("invalid Prometheus journal or seal entry %q", entry.Name())
		}
		path := filepath.Join(dir, entry.Name())
		if temporary {
			if !recovering {
				continue
			}
			if err := os.RemoveAll(path); err != nil {
				return err
			}
			continue
		}
		if err := visit(path, sequence); err != nil {
			return fmt.Errorf("recover Prometheus %s: %w", name, err)
		}
	}
	if !recovering {
		return nil
	}
	return syncPrometheusDir(dir)
}

func (p *PrometheusStore) ConfigureWriteLimits(defaults prom.WriteLimits, path string) error {
	return p.limits.Configure(defaults, path)
}

func (p *PrometheusStore) Reader() *prompart.Reader { return p.reader }

// UploadedBlocks exposes the owner's backfill publication sink.
func (p *PrometheusStore) UploadedBlocks() *prompart.UploadedBlocks { return p.uploads }

func (p *PrometheusStore) AppendPrometheus(ctx context.Context, tenant string, batch []prom.WriteSeries) (error, error) {
	return p.AppendPrometheusTyped(ctx, tenant, batch, publicprom.AuxiliaryBatch{}, time.Now())
}

func (p *PrometheusStore) AppendPrometheusTyped(ctx context.Context, tenant string, batch []prom.WriteSeries, aux publicprom.AuxiliaryBatch, arrival time.Time) (error, error) {
	return p.enqueue(ctx, promRequest{tenant: tenant, batch: batch, aux: aux, arrival: arrival.UnixMilli(), now: arrival})
}

func (p *PrometheusStore) AppendPrometheusRules(ctx context.Context, tenant string, batch []prom.WriteSeries, aux publicprom.AuxiliaryBatch, arrival time.Time) (error, error) {
	return p.enqueue(ctx, promRequest{tenant: tenant, batch: batch, aux: aux, arrival: arrival.UnixMilli(), now: arrival, rule: true})
}

// AppendPrometheusOTLP preserves OTLP admission until its own limits are
// implemented. Its samples still belong to the same tenant head.
func (p *PrometheusStore) AppendPrometheusOTLP(ctx context.Context, tenant string, batch []prom.WriteSeries, aux publicprom.AuxiliaryBatch, arrival time.Time) (error, error) {
	return p.enqueue(ctx, promRequest{tenant: tenant, batch: batch, aux: aux, arrival: arrival.UnixMilli(), now: arrival, otlp: true})
}

func (p *PrometheusStore) enqueue(ctx context.Context, req promRequest) (error, error) {
	if p.metrics != nil && !req.rule && req.ruler == nil {
		req.visibleArrival = prommetrics.Arrival(ctx)
	}

	w := promWrite{promRequest: req, result: make(chan promWriteResult, 1)}
	if size := req.speculativeJournalSize(); size != 0 && ctx.Err() == nil {
		select {
		case <-p.stop:
		case encoder := <-p.journalEncoders:
			// Hold the slot through the ACK to bound both scratch and
			// payloads waiting for the owner.
			defer func() {
				if w.speculative != nil {
					<-w.speculative.done
				}
				p.journalEncoders <- encoder
			}()
			w.speculative = encoder.speculate(req, size)
		default:
		}
	}
	select {
	case <-p.stop:
		return nil, os.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	case p.writes <- w:
	}
	// Once queued, an ambiguous client disconnect cannot cancel durability.
	result := <-w.result
	return result.rejected, result.err
}

func (p *PrometheusStore) run() {
	defer close(p.done)
	t := time.NewTicker(p.interval)
	defer t.Stop()
	var limitTicks <-chan time.Time
	if p.limits != nil {
		reload := time.NewTicker(time.Second)
		defer reload.Stop()
		limitTicks = reload.C
	}
	var retentionTicks <-chan time.Time
	if p.limits.BlockRetention() != nil || p.limits.Reloads() || len(p.retention.reclaims) != 0 {
		retention := time.NewTicker(promRetentionInterval)
		defer retention.Stop()
		retentionTicks = retention.C
		p.startRetention(time.Now())
	}
	var journalTicks <-chan time.Time
	if p.journalLease != nil {
		renew := time.NewTicker(promJournalRenewInterval)
		defer renew.Stop()
		journalTicks = renew.C
	}
	var archiveTicks <-chan time.Time
	if p.archive.policy != nil {
		archive := time.NewTicker(p.archive.policy.Interval)
		defer archive.Stop()
		archiveTicks = archive.C
	}
	writeSource, stop := p.writes, p.stop
	var groups <-chan []promWrite
	var pendingWrite chan promWrite
	var retentionDue time.Time
	if p.pipelineJournal {
		collected := make(chan []promWrite)
		go p.collectPromWriteGroups(collected)
		// The collector stops intake and hands over every dequeued request
		// before closing its output.
		groups, writeSource, stop = collected, nil, nil
	} else if p.journalGroupWindow > 0 {
		pendingWrite = make(chan promWrite, 1)
	}
owner:
	for {
		var writes []promWrite
		select {
		case <-stop:
			select {
			case write := <-pendingWrite:
				// This request was already dequeued to size the previous group.
				p.commit([]promWrite{write})
			default:
			}
			break owner
		case group, ok := <-groups:
			if !ok {
				break owner
			}
			writes = group
		case <-journalTicks:
			err := p.journalLease.Check(context.Background())
			if err != nil {
				zapwriter.Logger("prometheus").Warn("refresh S3 journal ownership", zap.Error(err))
			}
		case <-limitTicks:
			if err := p.limits.Reload(); err != nil {
				zapwriter.Logger("prometheus").Warn("reload tenant write limits", zap.Error(err))
			}
		case now := <-retentionTicks:
			if p.archive.pending != nil {
				retentionDue = now
			} else {
				p.startRetention(now)
			}
		case result := <-p.retention.pending:
			p.finishRetention(result)
			p.continueArchive()
		case result := <-p.archive.pending:
			p.finishArchive(result)
			if !retentionDue.IsZero() {
				p.startRetention(retentionDue)
				retentionDue = time.Time{}
			}
			p.continueArchive()
		case now := <-archiveTicks:
			p.startArchive(now)
		case result := <-p.sealing:
			p.finishSeal(result)
		case <-t.C:
			p.startSeal()
		case first := <-writeSource:
			var buffer [promImmediateGroupSize]promWrite
			var next *promWrite
			writes, next = p.collectPromWrites(append(buffer[:0], first))
			writeSource = p.writes
			if next != nil {
				pendingWrite <- *next
				writeSource = pendingWrite
			}
		}
		if writes == nil {
			continue
		}
		if p.rulerEnabled {
			p.commitWithRulerGenerations(writes)
		} else {
			p.commit(writes)
		}
		if p.rows >= p.maxRows || p.bytes >= promPendingBytes {
			p.startSeal()
		}
	}
	if p.retention.pending != nil {
		p.retention.cancel()
		p.finishRetention(<-p.retention.pending)
	}
	if p.archive.pending != nil {
		p.archive.cancel()
		p.finishArchive(<-p.archive.pending)
	}
	if p.sealing != nil {
		p.finishSeal(<-p.sealing)
	}
	p.startSeal()
	if p.sealing != nil {
		p.finishSeal(<-p.sealing)
	}
}

// A failed archive PUT can leave an object behind. Keep the one prepared
// group until its exact frame is reconciled, before admitting other writes.
type promJournalCommit struct {
	batches     map[string][]prom.WriteSeries
	payloads    [][]byte
	auxRequests []promJournalAux
	hasAux      bool
	auxiliary   []byte
	ruler       *promRulerReceipt
	ingestion   []promJournalIngestion
}

type promJournalAux struct {
	index   int
	request promRequest
}

type promJournalIngestion struct {
	tenant  string
	count   int
	rule    bool
	arrival time.Time
	route   prommetrics.WriteRoute
}

func (p *PrometheusStore) commit(writes []promWrite) {
	if p.err == nil && p.sealing != nil && (p.rows >= p.maxRows || p.bytes >= promPendingBytes) {
		p.finishSeal(<-p.sealing)
		p.startSeal()
	}
	var buffer [promImmediateGroupSize]error
	rejected := buffer[:min(len(writes), len(buffer))]
	if len(writes) > len(buffer) {
		rejected = make([]error, len(writes))
	}
	p.accountingMu.Lock()
	var commitErr error
	if p.err == nil && p.journalLease != nil {
		if p.archivePending != nil {
			commitErr = p.finishPromJournal(p.archivePending, nil)
			if commitErr == nil {
				p.archivePending = nil
			}
		} else {
			// Duplicate-only writes have no new frame to publish, but an
			// expired owner must still refuse them.
			commitErr = p.journalLease.Check(context.Background())
		}
	}
	if p.err == nil && commitErr == nil && p.reclaim != nil {
		commitErr = p.reservePromJournalGroup(writes)
		if commitErr == nil {
			defer p.reclaim.ReleaseUnusedJournalCredit()
		}
	}
	if p.err == nil && commitErr == nil {
		group := promJournalCommit{
			batches:   make(map[string][]prom.WriteSeries),
			payloads:  make([][]byte, 0, len(writes)),
			ingestion: make([]promJournalIngestion, 0, len(writes)),
		}
		accepted := promAcceptedPoints{points: make(map[string][]points.Point)}
		var metadata promMetadataAdmission
		var compression *promJournalCompression
		if p.pipelineJournal && len(writes) > 1 {
			compression = new(promJournalCompression)
		}
		for i, w := range writes {
			if w.ruler != nil {
				done, reject := p.checkRulerReceipt(w.ruler)
				if done {
					rejected[i] = reject
					continue
				}
			}
			req := w.promRequest
			var reject error
			if req.ruler == nil || (!req.ruler.replay && len(req.batch) != 0) {
				limits := p.writeLimits(req.tenant)
				var census *promSeriesLimitIndex
				if limits != nil {
					if !w.otlp && limits.RateLimited() {
						if err := p.admitPromWrite(req, *limits); err != nil {
							rejected[i] = err
							if p.metrics != nil {
								p.metrics.Reject(prommetrics.RemoteWrite, prommetrics.RateLimit, promWriteSamples(req))
							}
							continue
						}
					}
					if limits.SeriesLimited() {
						census = p.seriesLimitIndex(req.tenant)
					}
				}
				var err error
				req, reject, err = p.admitPrometheus(req, &accepted, limits, census)
				rejected[i], p.err = reject, err
				if err != nil {
					break
				}
				if len(req.aux.Metadata) != 0 && limits != nil && !req.otlp && (limits.MaxMetadataPerUser > 0 || limits.MaxMetadataPerMetric > 0) {
					req.aux.Metadata = metadata.admit(p.aux.tenants[req.tenant], req.tenant, req.aux.Metadata, req.arrival, *limits)
				}
			} else if req.ruler.replay {
				req.batch = nil
				reject = req.ruler.result.rejection()
				rejected[i] = reject
			}
			ingestion := promJournalIngestion{tenant: req.tenant, count: req.ingested, rule: req.rule}
			if len(req.batch) != 0 && !req.visibleArrival.IsZero() {
				ingestion.arrival, ingestion.route = req.visibleArrival, req.writeRoute()
			}
			if ingestion.count != 0 || !ingestion.arrival.IsZero() {
				group.ingestion = append(group.ingestion, ingestion)
			}
			if len(req.aux.Series) != 0 {
				req.aux.Series, rejected[i] = p.admitExemplarSeries(req.tenant, req.aux.Series, rejected[i])
			}
			if req.ruler != nil {
				if !req.ruler.replay && req.ruler.invalid != nil {
					var ingester *promIngesterError
					if !errors.As(reject, &ingester) {
						reject = req.ruler.invalid
						rejected[i] = reject
					}
				}
				if reject != nil {
					req.ruler.result.rejected = reject.Error()
				}
				req.ruler.invalid = nil
				group.ruler = req.ruler
				group.hasAux = true
			}
			if len(req.batch) == 0 && req.aux.Empty() && len(req.head) == 0 && req.ruler == nil {
				continue
			}
			if p.portableCheckpoint && (!req.aux.Empty() || len(req.head) != 0 || req.ruler != nil) {
				group.auxiliary = appendPromCheckpointAuxiliary(group.auxiliary, req)
			}
			if len(req.head) != 0 {
				group.hasAux = true
			}
			if !req.aux.Empty() {
				group.hasAux = true
				group.auxRequests = append(group.auxRequests, promJournalAux{i, req})
			}
			group.payloads, p.err = p.encoder.appendAdmitted(group.payloads, w, req, compression)
			if p.err != nil {
				break
			}
			group.batches[req.tenant] = append(group.batches[req.tenant], req.batch...)
		}
		if compression != nil {
			// Even on admission or encoding error, release the worker's
			// buffer before the owner can reuse the encoder.
			compression.finish(group.payloads)
		}
		if p.err == nil {
			commitErr = p.finishPromJournal(&group, rejected)
			if errors.Is(commitErr, errPromJournalRetry) {
				p.archivePending = new(promJournalCommit)
				*p.archivePending = group
			}
		}
	}
	if p.err != nil {
		commitErr = p.err
	}
	p.accountingFailed = p.err != nil || p.archivePending != nil
	p.accountingMu.Unlock()
	if commitErr != nil && p.journalLease != nil {
		zapwriter.Logger("prometheus").Warn("S3 journal write unavailable", zap.Error(commitErr))
		commitErr = errors.Join(prom.ErrWriteOwnerUnavailable, commitErr)
	}
	for i, write := range writes {
		write.result <- promWriteResult{rejected[i], commitErr}
	}
}

func (p *PrometheusStore) finishPromJournal(group *promJournalCommit, rejected []error) error {
	if len(group.payloads) != 0 {
		first := p.sequence + 1
		type preparedHead struct {
			view  prompart.FloatHead
			count int
			err   error
		}
		var preparing chan preparedHead
		if p.pipelineJournal && len(group.payloads) > 1 && len(group.batches) != 0 {
			// Build the immutable head while the journal is being written.
			// Only this owner can publish it, after receiving the receipt.
			preparing = make(chan preparedHead)
			go func() {
				view, count, err := p.preparePrometheusHead(group.batches)
				preparing <- preparedHead{view, count, err}
			}()
		}
		pin, err := p.writePromJournal(first, group.payloads)
		var head preparedHead
		if preparing != nil {
			// Join even after a failed PUT. Reconciliation owns the same
			// batch and must never overlap a worker from the failed attempt.
			head = <-preparing
		}
		if err != nil {
			err = fmt.Errorf("commit Prometheus request group: %w", err)
			if !errors.Is(err, errPromJournalRetry) {
				// A failed local sync can have an uncertain outcome. Stop
				// accepting writes and let recovery decide the frontier.
				p.err = err
			}
			return err
		}
		p.sequence += uint64(len(group.payloads))
		p.delta.groups = append(p.delta.groups, promCheckpointGroup{first: first, auxiliary: group.hasAux, pin: pin})
		p.delta.auxiliary = append(p.delta.auxiliary, group.auxiliary...)
		p.bytes += len(group.auxiliary)
		if preparing == nil {
			p.err = p.publishHead(group.batches)
		} else if p.err = head.err; p.err == nil {
			p.appendPrometheusHead(group.batches, head.view, head.count)
		}
		if p.err != nil {
			return p.err
		}
		if p.metrics != nil {
			now := time.Now()
			for _, req := range group.ingestion {
				if !req.arrival.IsZero() {
					p.metrics.ObserveVisible(req.route, now.Sub(req.arrival))
				}
			}
		}
		if group.ruler != nil {
			p.err = p.restoreRulerReceipt(group.ruler.tenant, group.ruler)
			if p.err != nil {
				return p.err
			}
		}
		if len(group.auxRequests) != 0 {
			p.auxMu.Lock()
			for _, entry := range group.auxRequests {
				i, req := entry.index, entry.request
				reject := p.aux.apply(req.tenant, req.aux, req.arrival)
				if rejected != nil && rejected[i] == nil {
					rejected[i] = reject
				}
			}
			p.auxMu.Unlock()
		}
	}
	// Samples in the group become visible together. Use the publication
	// time for the shared rate clock so queued requests cannot change a
	// window that closed before their samples committed.
	now := time.Now()
	for _, req := range group.ingestion {
		if req.count != 0 {
			p.recordPromIngestion(req.tenant, now, req.count, req.rule)
		}
	}
	return nil
}

func (p *PrometheusStore) publishHead(batches map[string][]prom.WriteSeries) error {
	view, count, err := p.preparePrometheusHead(batches)
	if err != nil {
		return err
	}
	p.appendPrometheusHead(batches, view, count)
	return nil
}

func (p *PrometheusStore) appendPrometheusHead(batches map[string][]prom.WriteSeries, view prompart.FloatHead, count int) {
	p.reader.AppendFloatHead(view)
	p.pendingBlocks += count
	if p.pending == nil {
		p.pending = make(map[string][]prom.WriteSeries)
	}
	for tenant, batch := range batches {
		for i := range batch {
			s := &batch[i]
			// The published head owns these labels now. Pending seals use Name.
			s.HeadLabels = prom.WriteLabels{}
			p.rows += len(s.Data) + len(s.Samples)
			p.bytes += len(s.Name) + 32 + 16*len(s.Data)
			for _, sample := range s.Samples {
				p.bytes += typedSampleBytes(sample)
			}
		}
		p.pending[tenant] = append(p.pending[tenant], batch...)
	}
}

func (p *PrometheusStore) startSeal() {
	if p.err != nil || p.archivePending != nil || p.sealing != nil || p.sequence == p.sealed {
		return
	}
	first, last, pending := p.sealed+1, p.sequence, p.pending
	count, overlaps := p.pendingBlocks, p.archive.format
	prior, delta := p.checkpointChain, p.takeCheckpoint()
	retired := p.retired
	p.pending, p.rows, p.bytes, p.pendingBlocks = nil, 0, 0, 0
	p.sealing = make(chan promSealResult, 1)
	go func(done chan<- promSealResult) {
		ctx := context.Background()
		head, err := p.reader.PrepareFloatSealHead(count, pending, overlaps)
		result := promSealResult{last: last, retired: retired, err: err}
		if result.err == nil {
			result.seal, result.err = prompart.PublishFloatSeal(ctx,
				filepath.Join(p.parts, promSequence("seal", last)), p.id, first, last, p.reader.WithFloatSealLabelBounds(head), p.indexed)
		}
		if result.err == nil {
			result.checkpoint = p.saveCheckpoint(ctx, result.seal, first, last, prior, delta)
			if p.retireJournal && result.checkpoint != (v2part.Digest{}) && retired.through == first-1 {
				result.retired = p.retireCheckpointedJournal(last, result.checkpoint, delta.groups)
			}
		}
		done <- result
		if result.err == nil && p.blockPublication != nil && p.writerCache == nil {
			p.blockPublication.noteSeal(last)
		}
	}(p.sealing)
}

func (p *PrometheusStore) finishSeal(result promSealResult) {
	p.sealing = nil
	if result.err != nil {
		p.err = errors.Join(p.err, fmt.Errorf("seal Prometheus parts: %w", result.err))
		return
	}
	p.reader.InstallFloatSeal(result.seal, p.pendingBlocks)
	if p.archive.policy != nil {
		file := promRecoveryFile{path: filepath.Join(p.parts, promSequence("seal", result.last)), sequence: result.last}
		p.archive.recent = append(p.archive.recent, promArchiveInput{file, p.sealed + 1, result.seal})
	}
	p.sealed = result.last
	if p.writerCache != nil {
		p.blockPublication.noteSeal(result.last)
	}
	p.checkpointChain = result.checkpoint
	if result.retired.through != 0 {
		p.retired = result.retired
	}
}

func (p *PrometheusStore) saveCheckpoint(ctx context.Context, seal prompart.FloatSeal, first, last uint64, prior v2part.Digest, delta promCheckpointDelta) v2part.Digest {
	if first != 1 && prior == (v2part.Digest{}) {
		return v2part.Digest{}
	}
	digest, err := p.writeCheckpoint(ctx, seal, first, last, prior, delta)
	if err != nil {
		zapwriter.Logger("prometheus").Warn("write Prometheus seal checkpoint", zap.Uint64("last", last), zap.Error(err))
		return v2part.Digest{}
	}
	return digest
}

func (p *PrometheusStore) Close() error {
	p.closed.Do(func() {
		close(p.stop)
		<-p.done
		p.err = errors.Join(p.err, p.closeBlockPublication())
		if catalog := p.archive.compact; catalog != nil {
			catalog.preparation.close()
		}
		p.encoder.zstd.Close()
		if p.journalLease != nil {
			p.err = errors.Join(p.err, p.journalLease.Close())
		}
		p.err = errors.Join(p.err, p.reader.Close(), v2root.Release(p.root))
	})
	return p.err
}
