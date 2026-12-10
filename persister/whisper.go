package persister

import (
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	whisper "github.com/go-graphite/go-whisper"

	"go.uber.org/zap"

	"github.com/go-graphite/go-carbon/helper"
	"github.com/go-graphite/go-carbon/internal/phasecpu"
	"github.com/go-graphite/go-carbon/internal/restartcpu"
	"github.com/go-graphite/go-carbon/internal/stagetime"
	"github.com/go-graphite/go-carbon/internal/whisperpath"
	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-carbon/tags"
	"github.com/lomik/zapwriter"
)

const storeMutexCount = 1 << 15 // 32768
const maxPathLength = helper.MaxWhisperPathLength
const maxFilenameLength = helper.MaxWhisperFilenameLength

type StoreFunc func(metric string)

// Whisper write data to *.wsp files
type Whisper struct {
	helper.Stoppable
	liveSettings             atomic.Pointer[whisperSettings]
	reloadMu                 sync.Mutex
	ioMu                     sync.RWMutex
	recv                     func(chan bool) string
	warmFirst                bool
	warmPending              *warmReservations
	warmOriginalRecv         func(chan bool) string
	warmOriginalTryRecv      func() string
	tryRecv                  func() string
	storeUpdateBatchSize     int
	startupReady             <-chan struct{}
	startupGate              <-chan struct{}
	startupDone              <-chan struct{}
	startupWait              time.Duration
	startupStarted           atomic.Int64
	startupFull              func() bool
	startupProgress          func() (uint64, uint64)
	startupCheckpointLoading func() bool
	startupReleased          func(time.Time)
	startupGrace             time.Duration
	startupReleases          *prometheus.CounterVec
	startupRegisterer        prometheus.Registerer
	pop                      func(string) (*points.Points, bool)
	confirm                  func(*points.Points)
	popConfirm               func(string) (*points.Points, bool)
	requeue                  func(*points.Points)
	backlogged               func() bool
	recovering               func() bool
	restartBudget            *restartcpu.Budget
	restartFloor             func() float64
	restartBacklog           func() bool
	restartTicker            atomic.Pointer[helper.ThrottleTicker]
	restartRateMu            sync.Mutex
	restartRate              int
	restartStopping          bool
	writeoutReady            func(string) bool
	metricStore              MetricStore
	incrementalStore         IncrementalMetricStore
	incrementalScratch       string
	incrementalCapture       [incrementalCaptureShards]sync.Once
	incrementalCaptureErrors [incrementalCaptureShards]error
	incrementalArchive       string
	incrementalPriority      atomic.Pointer[func(string)]
	// incrementalComplete routes writes to the store without an ownership
	// check once the migration has left no originals.
	incrementalComplete     atomic.Bool
	mirrorImportMissing     bool
	mirrorFiles             bool
	mirrorState             *MirrorState
	tagsEnabled             bool
	taggedFn                func(string, bool)
	schemas                 WhisperSchemas
	aggregation             *WhisperAggregation
	workersCount            int
	rootPath                string
	whisperNow              func() time.Time
	created                 uint32 // counter
	nameTooLong             uint32 // counter: points dropped for metric names the store refuses
	nameTooLongLogged       atomic.Int64
	nameTooLongTotal        atomic.Uint64
	updateOperations        uint32 // counter
	committedPointsTotal    atomic.Uint64
	committedPointsReported atomic.Uint64
	writeDroppedPoints      atomic.Uint64
	oooDiscardedPoints      uint32 // counter
	oooDiverted             uint32 // counter
	oooCompactions          uint32 // counter
	oooCompactErrors        uint32 // counter
	extended                uint32 // counter
	sparse                  bool
	flock                   bool
	compressed              bool
	hashFilenames           bool
	removeEmptyFile         bool
	maxUpdatesPerSecond     int
	autoUpdate              autoUpdateRate
	updateTicker            *helper.ThrottleTicker
	storeMutex              [storeMutexCount]sync.Mutex
	storePending            [storeMutexCount]map[string]chan struct{}
	// converting names metrics whose original is being imported. Their
	// writeouts are deferred instead of holding a store stripe for the import.
	converting sync.Map
	// reclaimedDirectories coalesces directory syncs after unlinking originals.
	reclaimedDirectories directorySyncs
	// reclaimMu serializes reclaimer lifecycle calls; workers only take ioMu.
	reclaimMu sync.Mutex
	// reclaim, when set, unlinks converted originals later in batches.
	reclaim      *deferredReclaim
	conversionIO *conversionSlot
	writeStats   persisterWriteStats
	mockStore    func() (StoreFunc, func())
	logger       *zap.Logger
	createLogger *zap.Logger

	oooCompactionChecks   uint32 // counter
	oooCompactionDeferred uint32 // counter
	// overlapSeen holds the go-whisper replay counts already reported.
	overlapMu   sync.Mutex
	overlapSeen map[whisper.OverlapKind]uint64

	// outOfOrder diverts points the compressed format rejects into a sidecar
	// file and folds them back in periodically. See go-whisper's ooo.go.
	outOfOrder struct {
		enabled   bool
		rate      int
		threshold int64
		ticker    *helper.ThrottleTicker
		policy    whisper.OutOfOrderMergeOptions
	}

	onlineMigration struct {
		enabled bool
		rate    int
		ticker  *helper.ThrottleTicker

		schema            bool
		xff               bool
		aggregationMethod bool

		stat struct {
			total               uint32
			errors              uint32
			schema              uint32
			xff                 uint32
			aggregationMethod   uint32
			physicalSizeChanges int64
			logicalSizeChanges  int64
		}
	}
	prometheus whisperPrometheus
	// blockThrottleNs        uint64 // sum ns counter
	// blockQueueGetNs        uint64 // sum ns counter
	// blockAvoidConcurrentNs uint64 // sum ns counter
	// blockUpdateManyNs      uint64 // sum ns counter
}

// NewWhisper create instance of Whisper
type whisperPrometheus struct {
	enabled             bool
	outOfOrderWriteLags *writeLagHistogram
}

func NewWhisper(
	rootPath string,
	schemas WhisperSchemas,
	aggregation *WhisperAggregation,
	recv func(chan bool) string,
	pop func(string) (*points.Points, bool),
	confirm func(*points.Points),
	popConfirm func(string) (*points.Points, bool)) *Whisper {

	return &Whisper{
		recv:                 recv,
		pop:                  pop,
		confirm:              confirm,
		popConfirm:           popConfirm,
		schemas:              schemas,
		aggregation:          aggregation,
		workersCount:         1,
		storeUpdateBatchSize: 1,
		rootPath:             rootPath,
		logger:               zapwriter.Logger("persister"),
		createLogger:         zapwriter.Logger("whisper:new"),
		// A reloaded persister reports only replays since it started.
		overlapSeen: overlapUpdateCounts(),
	}
}

// InitPrometheus attaches persister observations to the registry's histogram.
// Config reload replaces the persister but retains its registry and counts.
func (p *Whisper) InitPrometheus(reg prometheus.Registerer) {
	p.startupRegisterer = reg
	p.initStartupGateMetrics()
	p.initAutoUpdateMetrics(reg)
	if p.restartBudget != nil {
		p.restartBudget.InitPrometheus(reg)
	}
	histogram := newWriteLagHistogram()
	p.prometheus = whisperPrometheus{
		enabled:             true,
		outOfOrderWriteLags: histogram,
	}
	if err := reg.Register(histogram); err != nil {
		var registered prometheus.AlreadyRegisteredError
		if !errors.As(err, &registered) {
			panic(err)
		}
		existing, ok := registered.ExistingCollector.(*writeLagHistogram)
		if !ok {
			panic(err)
		}
		p.prometheus.outOfOrderWriteLags = existing
	}
	if err := reg.Register(newOverlapUpdatesCollector()); err != nil {
		var registered prometheus.AlreadyRegisteredError
		if !errors.As(err, &registered) {
			panic(err)
		}
	}
}

// SetOnlineMigration enable online migration
func (p *Whisper) EnableOnlineMigration(rate int, scope []string) {
	p.onlineMigration.enabled = true
	p.onlineMigration.rate = rate

	if len(scope) > 0 {
		for _, s := range scope {
			switch s {
			case "xff":
				p.onlineMigration.xff = true
			case "aggregationMethod":
				p.onlineMigration.aggregationMethod = true
			case "schema":
				p.onlineMigration.schema = true
			}
		}
	} else {
		p.onlineMigration.xff = true
		p.onlineMigration.aggregationMethod = true
		p.onlineMigration.schema = true
	}
}

// SetWorkers count
func (p *Whisper) SetWorkers(count int) {
	if count >= 1 {
		p.workersCount = count
	} else {
		p.workersCount = 1
	}
}

// SetSparse creation
func (p *Whisper) SetSparse(sparse bool) {
	p.sparse = sparse
}

// SetMaxUpdatesPerSecond
func (p *Whisper) SetMaxUpdatesPerSecond(maxUpdatesPerSecond int) {
	p.maxUpdatesPerSecond = maxUpdatesPerSecond
}

// SetFLock on create and open
func (p *Whisper) SetFLock(flock bool) {
	p.flock = flock
}

func (p *Whisper) SetCompressed(compressed bool) {
	p.compressed = compressed
}

// SetBacklogged lets workers exceed max-updates-per-second while backlogged
// reports true, so restored or accumulating points drain at full speed.
func (p *Whisper) SetBacklogged(backlogged func() bool) {
	p.backlogged = backlogged
}

// SetRecovering supplies urgent-restoration state for automatic rate sampling.
// Recovery raises the sampled target without bypassing token admission.
func (p *Whisper) SetRecovering(recovering func() bool) { p.recovering = recovering }

// SetRestartBudget gives mandatory writes priority over optional restart work.
// floor reports queued metrics / max delay. Set before Start.
func (p *Whisper) SetRestartBudget(budget *restartcpu.Budget, floor func() float64) {
	p.restartBudget, p.restartFloor = budget, floor
	if p.startupRegisterer != nil && budget != nil {
		budget.InitPrometheus(p.startupRegisterer)
	}
}

// SetRestartBacklog reports eligible work for shortfall diagnostics. Deferred
// batching alone must not be reported as a stalled writer. Set before Start.
func (p *Whisper) SetRestartBacklog(backlog func() bool) { p.restartBacklog = backlog }

// SetRequeue configures how failed writes are returned to the live cache.
func (p *Whisper) SetRequeue(requeue func(*points.Points)) {
	p.requeue = requeue
}

// SetWriteoutReady checks cache eligibility after serializing writers and
// before opening the file. Configure it before starting the persister.
func (p *Whisper) SetWriteoutReady(ready func(string) bool) {
	p.writeoutReady = ready
}

// EnableOutOfOrder diverts points that the compressed format rejects as too old
// into a sidecar file, and folds a sidecar back into its compressed file once it
// reaches thresholdBytes of physical size, at most rate metrics per second.
func (p *Whisper) EnableOutOfOrder(rate int, thresholdBytes int64) {
	p.outOfOrder.enabled = true
	p.outOfOrder.rate = rate
	p.outOfOrder.threshold = thresholdBytes
}

// SetOutOfOrderCompactionPolicy enables live-record/age checks instead of the
// physical-size trigger when minPoints is positive. The same rate budget limits
// scans as well as merges. Eligibility is checked on writes, not in background.
func (p *Whisper) SetOutOfOrderCompactionPolicy(minPoints int, maxPointAge, retentionMargin time.Duration) {
	p.outOfOrder.policy = whisper.OutOfOrderMergeOptions{
		MinPoints: minPoints, MaxPointAge: maxPointAge, RetentionMargin: retentionMargin,
	}
}

func (p *Whisper) SetRemoveEmptyFile(remove bool) {
	p.removeEmptyFile = remove
}

func (p *Whisper) SetHashFilenames(v bool) {
	p.hashFilenames = v
}

func (p *Whisper) SetMockStore(fn func() (StoreFunc, func())) {
	p.mockStore = fn
}

func (p *Whisper) SetTagsEnabled(v bool) {
	p.tagsEnabled = v
}

func (p *Whisper) SetTaggedFn(fn func(string, bool)) {
	p.taggedFn = fn
}

func (p *Whisper) registerOutOfOrderWriteLags(points []*whisper.TimeSeriesPoint) {
	if !p.prometheus.enabled {
		return
	}
	p.prometheus.outOfOrderWriteLags.observePoints(points, time.Now())
}
func (p *Whisper) updateMany(w *whisper.Whisper, path string, points []*whisper.TimeSeriesPoint) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("update many panic: %v", r)
			p.logger.Error("UpdateMany panic recovered",
				zap.String("path", path),
				zap.String("traceback", fmt.Sprint(r)),
			)
		}
	}()

	// start = time.Now()
	p.registerOutOfOrderWriteLags(points)
	err = w.UpdateMany(points)
	if err != nil {
		p.logger.Error("fail to update metric",
			zap.String("path", path),
			zap.Error(err),
		)
	}
	if w.Extended {
		atomic.AddUint32(&p.extended, 1)
		p.logger.Info("cwhisper file has extended", zap.String("path", path))
	}

	// update oooDiscardedPoints counter
	discardedPointsSinceOpen := w.GetDiscardedPointsSinceOpen()
	if discardedPointsSinceOpen > 0 {
		atomic.AddUint32(&p.oooDiscardedPoints, discardedPointsSinceOpen)
		p.logger.Debug("cwhisper file has ooo-discarded points",
			zap.Int("w.GetDiscardedPointsSinceOpen()", int(discardedPointsSinceOpen)),
			zap.String("path", path),
			zap.Any("points", points))
	}

	// oooDiscardedPoints counts what the compressed encoder rejected; these are
	// the ones that were saved to the sidecar rather than lost. The two rising
	// together means nothing is being dropped.
	if w.OutOfOrderPoints > 0 {
		atomic.AddUint32(&p.oooDiverted, w.OutOfOrderPoints)
		p.logger.Debug("cwhisper file diverted ooo points to sidecar",
			zap.Int("points", int(w.OutOfOrderPoints)),
			zap.String("path", path))
	}

	for _, nonFatalErr := range w.NonFatalErrors {
		p.logger.Warn("non-fatal whisper error",
			zap.String("path", path), zap.Error(nonFatalErr))
	}

	return err
}

// compactOutOfOrder folds a metric's out-of-order sidecar back into its
// compressed file, once the sidecar has grown enough to be worth a full file
// rewrite.
//
// Like online migration, budget acquisition never waits: with no budget left
// the sidecar stays where it is, and reads keep merging it. Eligible merges are
// synchronous. It returns the handle to carry on with, or nil when a failed
// merge cannot be followed by a reopen.
func (p *Whisper) compactOutOfOrder(w *whisper.Whisper, metric, path string) *whisper.Whisper {
	result, _, _ := p.compactOutOfOrderResult(w, metric, path)
	return result
}

// The bool requests full mirror repair after an uncertain merge; successful
// mirrored compaction returns its dirty archive windows instead.
func (p *Whisper) compactOutOfOrderResult(w *whisper.Whisper, metric, path string) (*whisper.Whisper, bool, []whisper.ArchiveWindow) {
	settings := p.settings()
	sidecar := w.OutOfOrderPath()
	if sidecar == "" {
		return w, false, nil
	}
	// Without a buffered token the receive below cannot succeed, so skip the
	// stat. This only peeks: tokens are consumed exactly as before. A closed
	// (zero-rate) ticker is empty and never merges either way.
	if len(settings.outOfOrder.ticker.C) == 0 {
		return w, false, nil
	}

	fi, err := os.Stat(sidecar)
	if err != nil {
		if !os.IsNotExist(err) {
			p.logger.Error("failed to stat out-of-order sidecar",
				zap.String("path", sidecar), zap.Error(p.simplifyPathError(err)))
		}
		return w, false, nil
	}

	// physical, not logical: sidecars are sparse, so their logical size is the
	// whole retention no matter how few points they actually hold
	size := fi.Size()
	if stat, ok := fi.Sys().(*syscall.Stat_t); ok {
		size = stat.Blocks * 512
	}
	if settings.outOfOrder.policy.MinPoints <= 0 && size < settings.outOfOrder.threshold {
		return w, false, nil
	}

	select {
	case hasCapacity := <-settings.outOfOrder.ticker.C:
		if !hasCapacity {
			return w, false, nil
		}
	default:
		// makes sure that it's a non-blocking process
		return w, false, nil
	}

	merged := true
	var windows []whisper.ArchiveWindow
	if settings.outOfOrder.policy.MinPoints > 0 {
		atomic.AddUint32(&p.oooCompactionChecks, 1)
	}
	switch {
	case p.mirrorFiles:
		merged, windows, err = w.MergeOutOfOrderWithArchiveWindows(settings.outOfOrder.policy)
	case settings.outOfOrder.policy.MinPoints > 0:
		merged, err = w.MergeOutOfOrderWithOptions(settings.outOfOrder.policy)
	default:
		err = w.MergeOutOfOrder()
	}
	if err == nil {
		if !merged {
			atomic.AddUint32(&p.oooCompactionDeferred, 1)
			return w, false, nil
		}
		atomic.AddUint32(&p.oooCompactions, 1)
		p.logger.Debug("merged out-of-order sidecar into cwhisper file",
			zap.String("path", path), zap.Int64("sidecarBytes", size))

		return w, false, windows
	}
	atomic.AddUint32(&p.oooCompactErrors, 1)
	p.logger.Error("failed to merge out-of-order sidecar",
		zap.String("metric", metric), zap.String("path", path), zap.Error(err))

	// Release any flock held by the old handle before opening the path again.
	// MergeOutOfOrder may already have closed it, so the close error is ignored.
	_ = w.Close()
	nw, err := whisper.OpenWithOptions(path, &whisper.Options{
		Sparse:     settings.sparse,
		FLock:      settings.flock,
		Compressed: settings.compressed,
		OutOfOrder: settings.outOfOrder.enabled,
		Now:        p.whisperNow,
	})
	if err != nil {
		p.logger.Error("failed to reopen whisper file after out-of-order merge failure",
			zap.String("path", path), zap.Error(p.simplifyPathError(err)))
		return nil, true, nil
	}

	return nw, true, nil
}

func storeMutexIndex(metric string) uint64 {
	// The noop writeout queue groups metrics by cache shard, selected using low
	// hash bits. Use high bits so each group can use the full store lock array.
	return (helper.HashString(metric) >> 32) & (storeMutexCount - 1)
}

func (p *Whisper) store(metric string) { p.storeTimed(metric, nil) }

func (p *Whisper) storeTimed(metric string, scratch *stagetime.Update) {
	// Every writeout's total time is recorded; one in stagetime.SampleEvery
	// also times its stages and labels its goroutine for CPU profiles.
	start := time.Now()
	ctx, timer := stagetime.StartReusable(phasecpu.Context(phasecpu.Persister), start, scratch)
	defer func() {
		timer.FinishUpdate(start)
	}()
	timer.Enter(stagetime.LockWait)
	// avoid concurrent store same metric
	// @TODO: may be flock?
	unlock := p.lockStoreMetrics([]string{metric})
	defer unlock()
	if _, converting := p.converting.Load(metric); converting {
		// The points stay cached; a later writeout routes them to the new owner.
		return
	}
	if p.writeoutReady != nil && !p.writeoutReady(metric) {
		return
	}

	var w *whisper.Whisper
	var path string
	if p.metricStore != nil {
		timer.Enter(stagetime.Route)
		shared, original, originalPath, err := p.incrementalWriteRoute(metric)
		if err != nil {
			if !errors.Is(err, errOriginalMetricPathRejected) {
				p.logger.Error("route incremental metric", zap.String("metric", metric), zap.Error(err))
			}
			return
		}
		if shared {
			p.storeShared(ctx, metric)
			return
		}
		w, path = original, originalPath
	}
	timer.Enter(stagetime.OriginalWrite)

	if w == nil {
		var ok bool
		if path, ok = p.whisperPath(metric); !ok {
			return
		}
	}
	var newFile bool
	if w == nil {
		w, newFile = p.openOrCreateWhisper(metric, path)
	}
	if w == nil {
		return
	}
	var err error
	w, err = p.migrateWhisper(w, newFile, metric, path)
	if err != nil {
		return
	}
	p.writeWhisper(w, metric, path)
}

func (p *Whisper) whisperPath(metric string) (string, bool) {
	settings := p.settings()
	var path string
	if settings.tagsEnabled && strings.IndexByte(metric, ';') >= 0 {
		path = tags.FilePath(p.rootPath, metric, p.hashFilenames) + ".wsp"
	} else {
		path = filepath.Join(p.rootPath, strings.ReplaceAll(metric, ".", "/")+".wsp")
	}

	if len(path) > maxPathLength {
		p.logger.Error("metric name exceeds limit",
			zap.String("path", path),
			zap.Error(errors.New("path too long")))
		p.dropNameTooLong(metric)
		return "", false
	}
	filenames := strings.Split(path, "/")
	for _, filename := range filenames {
		if len(filename) > maxFilenameLength {
			p.logger.Error("metric name exceeds limit",
				zap.String("path", path),
				zap.String("filename", filename),
				zap.Error(errors.New("filename too long")))
			p.dropNameTooLong(metric)
			return "", false
		}
	}

	return path, true
}

func (p *Whisper) sourceTime() time.Time {
	if p.whisperNow != nil {
		return p.whisperNow()
	}
	return whisper.Now()
}

func (p *Whisper) openWhisper(path string, existingOnly bool) (*whisper.Whisper, error) {
	settings := p.settings()
	return whisper.OpenWithOptions(path, &whisper.Options{
		Sparse:       settings.sparse,
		FLock:        settings.flock,
		Compressed:   settings.compressed,
		OutOfOrder:   settings.outOfOrder.enabled,
		ExistingOnly: existingOnly,
		Now:          p.whisperNow,
	})
}

func (p *Whisper) openOrCreateWhisper(metric, path string) (*whisper.Whisper, bool) {
	w, err := p.openWhisper(path, false)
	if err == nil {
		return w, false
	}
	if !p.prepareWhisperCreate(metric, path, err) {
		return nil, false
	}
	return p.createWhisper(metric, path), true
}

func (p *Whisper) prepareWhisperCreate(metric, path string, err error) bool {
	settings := p.settings()
	// create new whisper if file not exists
	if !os.IsNotExist(err) {
		// There are cases that new files are created but data are not saved
		// on disk due to edge issues like server panics/reboot. So it's
		// better to treat empty files as NotExist to work around this
		// problem.
		stat, err2 := os.Stat(path)
		if err2 != nil {
			p.logger.Error("failed to stat whisper file", zap.String("path", path), zap.Error(p.simplifyPathError(err2)))
		}
		if !settings.removeEmptyFile || err2 != nil || stat.Size() > 0 {
			p.logger.Error("failed to open whisper file", zap.String("path", path), zap.Error(p.simplifyPathError(err)))
			if errors.Is(err, syscall.ENAMETOOLONG) {
				p.dropNameTooLong(metric)
			}
			return false
		}
		if err := os.Remove(path); err != nil {
			p.logger.Error("failed to delete empty whisper file", zap.String("path", path), zap.Error(p.simplifyPathError(err)))
			if values, ok := p.popConfirm(metric); ok {
				p.writeDroppedPoints.Add(uint64(len(values.Data)))
			}
			return false
		}
		p.logger.Warn("deleted empty whisper file", zap.String("path", path))
	}

	return true
}

func (p *Whisper) createWhisper(metric, path string) *whisper.Whisper {
	settings := p.settings()
	schema, ok := settings.schemas.Match(metric)
	if !ok {
		p.logger.Error("no storage schema defined for metric", zap.String("metric", metric))
		return nil
	}

	aggr := settings.aggregation.Match(metric)
	if aggr == nil {
		p.logger.Error("no storage aggregation defined for metric", zap.String("metric", metric))
		return nil
	}

	compressed := settings.compressed
	if schema.Compressed != nil {
		compressed = *schema.Compressed
	}
	var obsolete []string
	if compressed {
		// Preserve CreateWithOptions' removal of an old incarnation's sidecar
		// when initialization uses a private name instead of the final path.
		obsolete = []string{whisper.OutOfOrderSidecarPath(path)}
	}
	w, err := whisperpath.Create(filepath.Dir(path), os.ModePerm, func() (*whisper.Whisper, error) {
		return whisperpath.CreateAtomic(path, func(tmp string) (*whisper.Whisper, error) {
			return whisper.CreateWithOptions(tmp, schema.Retentions, aggr.aggregationMethod, float32(aggr.xFilesFactor), &whisper.Options{
				Sparse:     settings.sparse,
				FLock:      settings.flock,
				Compressed: compressed,
				OutOfOrder: settings.outOfOrder.enabled,
				Now:        p.whisperNow,
			})
		}, func(path string) (*whisper.Whisper, error) { return p.openWhisper(path, false) }, obsolete...)
	})
	if err != nil {
		p.logger.Error("create new whisper file failed",
			zap.String("path", path),
			zap.Error(p.simplifyPathError(err)),
			zap.String("retention", schema.RetentionStr),
			zap.String("schema", schema.Name),
			zap.String("aggregation", aggr.name),
			zap.Float64("xFilesFactor", aggr.xFilesFactor),
			zap.String("method", aggr.aggregationMethodStr),
			zap.Bool("compressed", compressed),
		)
		return nil
	}

	if settings.tagsEnabled && settings.taggedFn != nil && strings.IndexByte(metric, ';') >= 0 {
		settings.taggedFn(metric, true)
	}

	p.createLogger.Debug("created",
		zap.String("path", path),
		zap.String("retention", schema.RetentionStr),
		zap.String("schema", schema.Name),
		zap.String("aggregation", aggr.name),
		zap.Float64("xFilesFactor", aggr.xFilesFactor),
		zap.String("method", aggr.aggregationMethodStr),
		zap.Bool("compressed", compressed),
	)

	atomic.AddUint32(&p.created, 1)

	return w
}

func (p *Whisper) migrateWhisper(w *whisper.Whisper, newFile bool, metric, path string) (*whisper.Whisper, error) {
	settings := p.settings()
	// Check if schema and aggregation is still up-to-date
	if !newFile && settings.onlineMigration.enabled {
		// errors are logged already
		var err error
		w, _, err = p.checkAndUpdateSchemaAndAggregation(w, metric)
		if err != nil {
			if w != nil {
				_ = w.Close()
			}
			w, err = whisper.OpenWithOptions(path, &whisper.Options{
				Sparse:     settings.sparse,
				FLock:      settings.flock,
				Compressed: settings.compressed,
				OutOfOrder: settings.outOfOrder.enabled,
			})
			if err != nil {
				p.logger.Error("failed to reopen whisper file after schema migration", zap.String("path", path), zap.Error(p.simplifyPathError(err)))
				return nil, err
			}
		}
	}
	return w, nil
}

func (p *Whisper) writeWhisper(w *whisper.Whisper, metric, path string) {
	settings := p.settings()
	defer func() {
		if w != nil {
			_ = w.Close()
		}
	}()

	values, exists := p.pop(metric)
	if !exists {
		return
	}

	// One backing array instead of one allocation per point.
	backing := make([]whisper.TimeSeriesPoint, len(values.Data))
	points := make([]*whisper.TimeSeriesPoint, len(values.Data))
	for i, r := range values.Data {
		backing[i] = whisper.TimeSeriesPoint{Time: int(r.Timestamp), Value: r.Value}
		points[i] = &backing[i]
	}

	start := time.Now()
	err := p.updateMany(w, path, points)
	p.writeStats.original.observe(len(values.Data), time.Since(start), err)
	if err != nil {
		if p.requeue != nil {
			p.requeue(values)
		}

		return
	}
	p.committedPointsTotal.Add(uint64(len(values.Data)))
	p.recordUpdate()
	if p.confirm != nil {
		defer p.confirm(values)
	}

	if settings.outOfOrder.enabled && settings.outOfOrder.ticker != nil {
		w = p.compactOutOfOrder(w, metric, path)
	}

	// TODO: produce realtime size info and forward it to carbonserver.trieIndex
	// fi := w.File().Stat()

	// atomic.AddUint64(&p.blockUpdateManyNs, uint64(time.Since(start).Nanoseconds()))

	if settings.tagsEnabled && settings.taggedFn != nil && strings.IndexByte(metric, ';') >= 0 {
		settings.taggedFn(metric, false)
	}
	if hint := p.incrementalPriority.Load(); hint != nil {
		(*hint)(metric)
	}
}

func (p *Whisper) worker(exit chan bool) {
	phasecpu.Set(phasecpu.Persister)
	defer phasecpu.Set(phasecpu.Other)
	var stageTimer stagetime.Update
	storeFunc := func(metric string) { p.storeTimed(metric, &stageTimer) }
	var doneCb func()
	if p.mockStore != nil {
		storeFunc, doneCb = p.mockStore()
	}

	startupPassed := p.startupGate == nil
LOOP:
	for {
		if p.throttleUpdates() {
			open, stopped := p.waitUpdateToken(exit)
			if stopped {
				return
			}
			if !open && p.settings().maxUpdatesPerSecond == -1 {
				continue LOOP
			}
		}

		metric := p.recv(exit)
		if metric == "" {
			// exit closed
			break LOOP
		}
		// Warm-first windows and refreshed queue snapshots can retain a name
		// whose batch has already been written. Do not spend mandatory floor
		// admission on that stale entry.
		if p.writeoutReady != nil && !p.writeoutReady(metric) {
			p.finishWarmName(metric)
			continue LOOP
		}
		if !startupPassed {
			select {
			case <-p.startupReady:
				select {
				case <-p.startupGate:
				case <-exit:
					return
				}
				startupPassed = true
			default:
				// Ordered restoration may need to drain before input opens.
			}
		}
		var metrics []string
		if p.mockStore == nil && p.canBatchShared() {
			metrics = []string{metric}
			for len(metrics) < p.settings().storeUpdateBatchSize && p.takeBatchToken() {
				next := p.tryRecv()
				if next == "" {
					break
				}
				if p.writeoutReady != nil && !p.writeoutReady(next) {
					p.finishWarmName(next)
					continue
				}
				metrics = append(metrics, next)
			}
		}
		if p.restartBudget != nil {
			ready := true
			if p.startupReady != nil {
				select {
				case <-p.startupReady:
				default:
					ready = false
				}
			}
			// An explicit ordered drain uses the automatic catch-up ceiling
			// even before intake opens, so CPU admission must start there too.
			if ready || p.settings().maxUpdatesPerSecond == -1 && p.autoUpdate.draining.Load() {
				if !p.restartBudget.WaitWriteoutBatch(exit, len(metrics)) {
					return
				}
			} else {
				p.restartBudget.BeginWriteout()
			}
		}
		var additional []string
		if len(metrics) > 0 {
			additional = metrics[1:]
			if len(metrics) > 1 {
				p.storeSharedBatchTimed(metrics, &stageTimer)
			} else {
				storeFunc(metric)
			}
		} else {
			storeFunc(metric)
		}
		if p.restartBudget != nil {
			p.restartBudget.EndWriteout()
		}
		p.finishWarmName(metric)
		for _, name := range additional {
			p.finishWarmName(name)
		}
		if doneCb != nil {
			doneCb()
		}
	}
}

// Stat callback
func (p *Whisper) Stat(send helper.StatCallback) {
	settings := p.settings()
	updateOperations := atomic.LoadUint32(&p.updateOperations)
	committedPoints := p.committedPointsDelta()
	atomic.AddUint32(&p.updateOperations, -updateOperations)

	created := atomic.LoadUint32(&p.created)
	atomic.AddUint32(&p.created, -created)
	nameTooLong := atomic.SwapUint32(&p.nameTooLong, 0)

	extended := atomic.LoadUint32(&p.extended)
	atomic.AddUint32(&p.extended, -extended)

	oooDiscardedPoints := atomic.LoadUint32(&p.oooDiscardedPoints)
	atomic.AddUint32(&p.oooDiscardedPoints, -oooDiscardedPoints)

	oooDiverted := atomic.LoadUint32(&p.oooDiverted)
	atomic.AddUint32(&p.oooDiverted, -oooDiverted)

	oooCompactions := atomic.LoadUint32(&p.oooCompactions)
	atomic.AddUint32(&p.oooCompactions, -oooCompactions)

	oooCompactErrors := atomic.LoadUint32(&p.oooCompactErrors)
	atomic.AddUint32(&p.oooCompactErrors, -oooCompactErrors)
	oooCompactionChecks := atomic.SwapUint32(&p.oooCompactionChecks, 0)
	oooCompactionDeferred := atomic.SwapUint32(&p.oooCompactionDeferred, 0)

	send("updateOperations", float64(updateOperations))
	send("committedPoints", float64(committedPoints))
	send("committed_points_total", float64(p.CommittedPoints()))
	send("write_dropped_points_total", float64(p.WriteDroppedPoints()))
	send("write_failed_points_total", float64(p.writeStats.shared.failedPoints.Load()+p.writeStats.original.failedPoints.Load()))
	if updateOperations > 0 {
		send("pointsPerUpdate", float64(committedPoints)/float64(updateOperations))
	} else {
		send("pointsPerUpdate", 0.0)
	}

	send("created", float64(created))
	send("nameTooLongDroppedPoints", float64(nameTooLong))
	send("name_too_long_dropped_points_total", float64(p.NameTooLongDroppedPoints()))
	send("oooDiscardedPoints", float64(oooDiscardedPoints))
	if settings.outOfOrder.enabled {
		// oooDiverted tracks how many of the oooDiscardedPoints above were
		// saved to a sidecar instead of lost
		send("oooDiverted", float64(oooDiverted))
		send("oooCompactions", float64(oooCompactions))
		send("oooCompactErrors", float64(oooCompactErrors))
		if settings.outOfOrder.policy.MinPoints > 0 {
			send("oooCompactionChecks", float64(oooCompactionChecks))
			send("oooCompactionDeferred", float64(oooCompactionDeferred))
		}
	}
	p.sendOverlapUpdates(send)
	send("maxUpdatesPerSecond", float64(settings.maxUpdatesPerSecond))
	if settings.maxUpdatesPerSecond == -1 {
		rate, target, reason := p.autoUpdateObservation()
		send("autoUpdateRate", rate)
		send("autoUpdateRateTarget", target)
		for _, label := range autoUpdateReasons {
			value := 0.0
			if label == reason {
				value = 1
			}
			send("autoUpdateRateReason."+label, value)
		}
	}
	send("workers", float64(p.workersCount))
	send("extended", float64(extended))

	if settings.onlineMigration.enabled {
		stat := &p.onlineMigration.stat

		total := atomic.LoadUint32(&stat.total)
		atomic.AddUint32(&stat.total, -total)
		send("onlineMigration.total", float64(total))

		errors := atomic.LoadUint32(&stat.errors)
		atomic.AddUint32(&stat.errors, -errors)
		send("onlineMigration.errors", float64(errors))

		schema := atomic.LoadUint32(&stat.schema)
		atomic.AddUint32(&stat.schema, -schema)
		send("onlineMigration.schema", float64(schema))

		xff := atomic.LoadUint32(&stat.xff)
		atomic.AddUint32(&stat.xff, -xff)
		send("onlineMigration.xff", float64(xff))

		aggregationMethod := atomic.LoadUint32(&stat.aggregationMethod)
		atomic.AddUint32(&stat.aggregationMethod, -aggregationMethod)
		send("onlineMigration.aggregationMethod", float64(aggregationMethod))

		physicalSizeChanges := atomic.LoadInt64(&stat.physicalSizeChanges)
		atomic.AddInt64(&stat.physicalSizeChanges, -physicalSizeChanges)
		send("onlineMigration.physicalSizeChanges", float64(physicalSizeChanges))

		logicalSizeChanges := atomic.LoadInt64(&stat.logicalSizeChanges)
		atomic.AddInt64(&stat.logicalSizeChanges, -logicalSizeChanges)
		send("onlineMigration.logicalSizeChanges", float64(logicalSizeChanges))
	}

}

// Start worker
func (p *Whisper) Start() error {
	if p.maxUpdatesPerSecond == -1 && p.autoUpdate.state == nil {
		return fmt.Errorf("automatic writeout rate requires cache state")
	}
	return p.StartFunc(func() error {
		p.liveSettings.Store(nil)
		p.updateTicker = helper.NewThrottleTicker(max(0, p.maxUpdatesPerSecond))
		if p.onlineMigration.enabled {
			p.onlineMigration.ticker = helper.NewHardThrottleTicker(p.onlineMigration.rate)
		}
		if p.outOfOrder.enabled {
			p.outOfOrder.ticker = helper.NewHardThrottleTicker(p.outOfOrder.rate)
		}

		p.liveSettings.Store(p.settings())
		p.startAutoUpdateRate()
		p.startWarmFirst()
		p.startStartupGate()
		p.startRestartWriteout()

		for i := 0; i < p.workersCount; i++ {
			p.Go(p.worker)
		}

		return nil
	})
}

func (p *Whisper) Stop() { p.stop(false) }

func (p *Whisper) stop(reloading bool) {
	p.StopFunc(func() {
		p.stopRestartTickerForReload(reloading)
		p.stopAutoUpdateRate()
		p.settings().updateTicker.Stop()

		if p.settings().onlineMigration.ticker != nil {
			p.settings().onlineMigration.ticker.Stop()
		}
		if p.settings().outOfOrder.ticker != nil {
			p.settings().outOfOrder.ticker.Stop()
		}
	})
	p.StopDeferredReclaim()
}

func (p *Whisper) GetRetentionPeriod(metric string) (int, bool) {
	settings := p.settings()
	schema, ok := settings.schemas.Match(metric)
	if !ok {
		return 0, false
	}

	retentionStep := schema.Retentions[0].SecondsPerPoint()

	return retentionStep, true
}

func (p *Whisper) GetAggrConf(metric string) (string, float64, bool) {
	settings := p.settings()
	aggr := settings.aggregation.Match(metric)
	if aggr == nil {
		return "", float64(0), false
	}

	return aggr.Name(), aggr.XFilesFactor(), true
}

// simplifyPathError retruns an error without path in the error message. This
// simpplies the log a bit as the path is usually printed separately and the
// new error message is easier to filter in elastic search and other tools.
func (*Whisper) simplifyPathError(err error) error {
	var perr *os.PathError
	if !errors.As(err, &perr) {
		return err
	}
	return fmt.Errorf("%s: %w", perr.Op, perr.Err)
}

func (p *Whisper) checkAndUpdateSchemaAndAggregation(w *whisper.Whisper, metric string) (*whisper.Whisper, bool, error) {
	settings := p.settings()
	// TODO: skip check and update if the config files has not been updated
	// for a long time and all the metrics have been validated? this only
	// help if the check is expensive, most likely it's not.

	logger := p.logger.Named("online_migration")
	schema, ok := settings.schemas.Match(metric)
	if !ok {
		logger.Error("no storage schema defined for metric", zap.String("metric", metric))
		return w, false, nil
	}
	aggr := settings.aggregation.Match(metric)
	if aggr == nil {
		logger.Error("no storage aggregation defined for metric", zap.String("metric", metric))
		return w, false, nil
	}

	compressed := settings.compressed
	if schema.Compressed != nil {
		compressed = *schema.Compressed
	}
	options := &whisper.Options{
		Sparse:     settings.sparse,
		FLock:      settings.flock,
		Compressed: compressed,
		OutOfOrder: settings.outOfOrder.enabled,
	}

	retentions := whisper.NewRetentionsNoPointer(w.Retentions())
	aggregationmethod := w.AggregationMethod()
	xFilesFactor := w.XFilesFactor()
	var updateSchema, updateXff, updateAggrMethod bool
	if schema.canMigrate(settings.onlineMigration.schema) && !retentions.Equal(schema.Retentions) {
		retentions = schema.Retentions
		updateSchema = true
	}
	if aggr.canMigrateXff(settings.onlineMigration.xff) && xFilesFactor != float32(aggr.xFilesFactor) {
		xFilesFactor = float32(aggr.xFilesFactor)
		updateXff = true
	}
	if aggr.canMigrateAggregationMethod(settings.onlineMigration.aggregationMethod) && aggregationmethod != aggr.aggregationMethod {
		aggregationmethod = aggr.aggregationMethod
		updateAggrMethod = true
	}

	// No config migration needed.
	if !updateSchema && !updateXff && !updateAggrMethod {
		return w, false, nil
	}

	select {
	case hasCapacity := <-settings.onlineMigration.ticker.C:
		if !hasCapacity {
			return w, false, nil
		}
	default:
		// makes sure that it's a non-blocking process
		return w, false, nil
	}

	if updateSchema {
		atomic.AddUint32(&p.onlineMigration.stat.schema, 1)
	}
	if updateXff {
		atomic.AddUint32(&p.onlineMigration.stat.xff, 1)
	}
	if updateAggrMethod {
		atomic.AddUint32(&p.onlineMigration.stat.aggregationMethod, 1)
	}
	atomic.AddUint32(&p.onlineMigration.stat.total, 1)

	var virtualSize, physicalSize int64
	if fiOld, err := w.File().Stat(); err != nil {
		logger.Error("failed to retrieve file info before migration", zap.String("metric", metric), zap.Error(err))
	} else {
		virtualSize = fiOld.Size()
		physicalSize = virtualSize
		if stat, ok := fiOld.Sys().(*syscall.Stat_t); ok {
			physicalSize = stat.Blocks * 512
		}
	}

	path := w.File().Name()

	// IMPORTANT: file has be re-opened after a call to Whisper.UpdateConfig
	if err := w.UpdateConfig(retentions, aggregationmethod, xFilesFactor, options); err != nil {
		logger.Error("failed to migrate/update configs (schema/aggregation/xff)", zap.String("metric", metric), zap.Error(err))
		atomic.AddUint32(&p.onlineMigration.stat.errors, 1)

		return w, false, err
	}

	// Retention migration replaces and closes the file. Aggregation-only
	// migration updates it in place, so release its flock before reopening.
	if !updateSchema {
		if err := w.Close(); err != nil {
			logger.Error("failed to close whisper file after config migration", zap.String("metric", metric), zap.Error(err))
			atomic.AddUint32(&p.onlineMigration.stat.errors, 1)
			return w, true, fmt.Errorf("close whisper file after config migration: %w", err)
		}
	}

	// reopen whisper file
	nw, err := whisper.OpenWithOptions(path, &whisper.Options{
		Sparse:     settings.sparse,
		FLock:      settings.flock,
		Compressed: compressed,
		OutOfOrder: settings.outOfOrder.enabled,
	})
	if err != nil {
		logger.Error("failed to reopen whisper file after config migration", zap.String("metric", metric), zap.Error(err))
		atomic.AddUint32(&p.onlineMigration.stat.errors, 1)
		return nil, true, fmt.Errorf("reopen whisper file after config migration: %w", err)
	}

	if fiNew, err := nw.File().Stat(); err != nil {
		logger.Error("failed to retrieve file info after migration", zap.String("metric", metric), zap.Error(err))
	} else {
		virtualSizeNew := fiNew.Size()
		physicalSizeNew := virtualSize
		if stat, ok := fiNew.Sys().(*syscall.Stat_t); ok {
			physicalSizeNew = stat.Blocks * 512
		}

		atomic.AddInt64(&p.onlineMigration.stat.logicalSizeChanges, virtualSizeNew-virtualSize)
		atomic.AddInt64(&p.onlineMigration.stat.physicalSizeChanges, physicalSizeNew-physicalSize)
	}

	return nw, true, err
}

// skipcq: RVV-A0005
func (p *Whisper) CheckPolicyConsistencies(rate int, printInconsistentMetrics bool) error {
	settings := p.settings()
	var summary struct {
		total              int
		errors             int
		brokenAggConfig    int
		brokenSchemaConfig int
		inconsistencies    struct {
			total       int
			aggregation int
			retention   int
			xff         int
		}
	}

	rateTicker := time.NewTicker(time.Second / time.Duration(rate))
	log.SetOutput(os.Stdout)

	printSummary := func() {
		pct := func(v int) float64 { return float64(v) / float64(summary.total) * 100 }
		log.Printf(
			"stats: total=%d errors=%d (%.2f%%) brokenAggConfig=%d (%.2f%%) brokenSchemaConfig=%d (%.2f%%) inconsistencies.total=%d (%.2f%%) inconsistencies.aggregation=%d (%.2f%%) inconsistencies.retention=%d (%.2f%%) inconsistencies.xff=%d (%.2f%%)\n",
			summary.total,
			summary.errors, pct(summary.errors),
			summary.brokenAggConfig, pct(summary.brokenAggConfig),
			summary.brokenSchemaConfig, pct(summary.brokenSchemaConfig),
			summary.inconsistencies.total, pct(summary.inconsistencies.total),
			summary.inconsistencies.aggregation, pct(summary.inconsistencies.aggregation),
			summary.inconsistencies.retention, pct(summary.inconsistencies.retention),
			summary.inconsistencies.xff, pct(summary.inconsistencies.xff),
		)
	}

	err := filepath.WalkDir(p.rootPath, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !strings.HasSuffix(path, ".wsp") || d.IsDir() {
			return err
		}

		<-rateTicker.C

		summary.total++

		metric := strings.TrimPrefix(strings.ReplaceAll(strings.TrimPrefix(strings.TrimSuffix(path, ".wsp"), p.rootPath), "/", "."), ".")

		schema, ok := settings.schemas.Match(metric)
		if !ok {
			summary.brokenSchemaConfig++
			log.Printf("no storage schema defined for metric: %s", metric)
			return nil
		}
		aggr := settings.aggregation.Match(metric)
		if aggr == nil {
			summary.brokenAggConfig++
			log.Printf("no storage aggregation defined for metric: %s", metric)
			return nil
		}

		file, err := whisper.OpenWithOptions(path, &whisper.Options{})
		if err != nil {
			summary.errors++
			log.Printf("failed to open %s: %s\n", path, err)
			return nil
		}
		defer file.Close()

		retentions := whisper.NewRetentionsNoPointer(file.Retentions())
		aggregationmethod := file.AggregationMethod()
		xFilesFactor := file.XFilesFactor()
		var inconsistencies []string
		if !retentions.Equal(schema.Retentions) {
			summary.inconsistencies.retention++
			inconsistencies = append(inconsistencies, "retention")
		}
		if xFilesFactor != float32(aggr.xFilesFactor) {
			summary.inconsistencies.xff++
			inconsistencies = append(inconsistencies, "xff")
		}
		if aggregationmethod != aggr.aggregationMethod {
			summary.inconsistencies.aggregation++
			inconsistencies = append(inconsistencies, "aggregation")
		}
		if len(inconsistencies) > 0 {
			summary.inconsistencies.total++
			if printInconsistentMetrics {
				log.Printf("inconsistent_metric: %s %s", strings.Join(inconsistencies, ","), metric)
			}
		}

		if (summary.total % 5000) == 0 {
			printSummary()
		}

		return nil
	})

	printSummary()

	return err
}
