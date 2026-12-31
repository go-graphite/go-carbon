package carbon

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"go.uber.org/zap"

	"github.com/go-graphite/go-carbon/api"
	"github.com/go-graphite/go-carbon/buckyd"
	"github.com/go-graphite/go-carbon/cache"
	"github.com/go-graphite/go-carbon/carbonserver"
	"github.com/go-graphite/go-carbon/helper"
	"github.com/go-graphite/go-carbon/helper/heartbeat"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/handoff"
	"github.com/go-graphite/go-carbon/internal/hostcapacity"
	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon"
	"github.com/go-graphite/go-carbon/internal/phasecpu"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	"github.com/go-graphite/go-carbon/internal/recovery"
	"github.com/go-graphite/go-carbon/internal/restartcpu"
	"github.com/go-graphite/go-carbon/internal/whisperio"
	"github.com/go-graphite/go-carbon/persister"
	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-carbon/receiver"
	promreceiver "github.com/go-graphite/go-carbon/receiver/prometheus"
	"github.com/go-graphite/go-carbon/receiver/socketstats"
	"github.com/go-graphite/go-carbon/tags"
	whisper "github.com/go-graphite/go-whisper"
	"github.com/lomik/zapwriter"

	// receivers
	"github.com/go-graphite/go-carbon/helper/malloc"
	http_receiver "github.com/go-graphite/go-carbon/receiver/http"
	kafka_receiver "github.com/go-graphite/go-carbon/receiver/kafka"
	pubsub_receiver "github.com/go-graphite/go-carbon/receiver/pubsub"
	tcp_receiver "github.com/go-graphite/go-carbon/receiver/tcp"
	udp_receiver "github.com/go-graphite/go-carbon/receiver/udp"
)

type NamedReceiver struct {
	receiver.Receiver
	Name string
}

type wspConfigRetriever struct {
	config *atomic.Pointer[Config]
}

func (r *wspConfigRetriever) MetricRetentions(metric string) (whisper.Retentions, bool) {
	schema, ok := r.config.Load().Whisper.Schemas.Match(metric)
	if !ok || len(schema.Retentions) == 0 {
		return nil, false
	}
	return schema.Retentions, true
}

func (r *wspConfigRetriever) MetricAggrConf(metric string) (whisper.AggregationMethod, float64, bool) {
	aggr := r.config.Load().Whisper.Aggregation.Match(metric)
	if aggr == nil {
		return 0, 0, false
	}
	return aggr.AggregationMethod(), aggr.XFilesFactor(), true
}

type App struct {
	v2              *v2Runtime
	v2CollectorOnce sync.Once
	// v2Now replaces the v2 core's rollup clock (window closure, idle
	// maintenance) in tests; nil uses wall time.
	v2Now func() time.Time
	// v2Stage observes v2 core stages in tests (e.g. holds owner hydration).
	v2Stage           func(string)
	promWriteOwner    *v2daemon.PrometheusStore
	promBlockUpload   *promBlockUpload
	promWriteReceiver *promreceiver.Receiver
	promWriteMetrics  *prommetrics.Owner
	promReadMemory    *promReadMemoryMetrics
	promSelectMemory  *promSelectMemoryMetrics

	// inputCleanupNotice is how long DumpStop waits for input cleanup before
	// it logs that reads stay available; zero means five seconds.
	inputCleanupNotice time.Duration

	sync.RWMutex
	ConfigFilename         string
	Config                 *Config
	Api                    *api.Api
	Cache                  *cache.Cache
	SocketStats            *socketstats.Collector
	Receivers              []*NamedReceiver
	CarbonLink             *cache.CarbonlinkListener
	Persister              *persister.Whisper
	Carbonserver           *carbonserver.CarbonserverListener
	MetricStore            *store.Store
	v2Graphite             *v2GraphiteRead
	v2Metrics              *v2Metrics
	v2Mirror               *shadowMirror
	mirrorState            *persister.MirrorState
	migrationLifecycle     sync.Mutex
	migrationCollectorOnce sync.Once
	liveStoreMigration     atomic.Pointer[liveStoreMigration]
	incrementalMigration   atomic.Pointer[incrementalStoreMigration]
	legacyWhisperDisabled  atomic.Bool
	completionConfig       *Config
	sharedStoreReads       atomic.Bool
	Buckyd                 *buckyd.Service
	Tags                   *tags.Tags
	Collector              *Collector // (!!!) Should be re-created on every change config/modules
	PromRegisterer         prometheus.Registerer
	PromRegistry           *prometheus.Registry
	configUnknownKeys      prometheus.Gauge
	internalStatsDropped   prometheus.Counter
	mallocCollector        *malloc.Collector
	mallocTrimmer          *malloc.Trimmer
	mallocTrimEvery        time.Duration
	mallocStats            bool
	phaseProfiler          *phasecpu.Profiler
	phaseInterval          time.Duration // the running profiler's settings
	phaseWindow            time.Duration
	exit                   chan bool
	FlushTraces            func()
	heartbeat              *heartbeat.Heartbeat
	heartbeatCacheMax      atomic.Int64
	heartbeatMetrics       atomic.Pointer[heartbeat.Heartbeat] // kept after stop for scrapes
	heartbeatUncleanStarts atomic.Int64
	heartbeatCollectorOnce sync.Once
	// cacheLimit is the resolved write-cache limit (see resolveCacheLimit).
	cacheLimit              atomic.Pointer[cacheLimit]
	cacheLimitCollectorOnce sync.Once
	// readRelease, when set, lets the next instance start while this one keeps
	// serving reads after a dump stop (see SetReadHandoff).
	readRelease             func()
	pendingStop             chan struct{}
	pendingDone             chan struct{}
	pendingRecoveryFailures atomic.Uint64
	readSuccessor           string
	// successorResolver, if set, tells DumpStop the binary the service
	// manager starts next when it differs from readSuccessor.
	successorResolver func() string
	handoffClaim      *handoff.Claim
	// inputClaim takes the stopping instance's input once reads are taken
	// over, if it offers input (see startReceivers).
	inputClaim        *handoff.Claim
	pendingInputReady chan struct{}
	// Input tails loaded before the receiver gate opens may include metrics
	// absent from the checkpoint. Their confirmations gate its retirement.
	pendingInputTails      []string
	pendingInputTailSource *cache.RecoverySource
	// checkpointOpen opens the pending checkpoint while the start opens
	// storage; restoreWithPendingReads takes it.
	checkpointOpen        *checkpointOpen
	startupInput          *startupInput
	startupCaptureState   atomic.Pointer[startupInput]
	inputTailOffsets      map[string]int64
	startupCapturedPoints uint64
	startupInputPauseAt   time.Time
	// A legacy mirrored predecessor may retain its store until the socket
	// handoff completes. These fields retain the early read/input takeover
	// until ordinary startup can attach the now-open store and persister.
	storeHandoffReady        bool
	storeHandoffMetrics      *helper.MetricQueue
	storeHandoffInputStarted bool
	inheritedInput           *handoff.Input
	storeInfoMu              sync.RWMutex
	storeInfoDB              *store.Store
	// metadataPrewarmDone holds the channel that closes when the start's
	// metadata cache prewarm ends (see startMetadataPrewarm); nil if none
	// started.
	metadataPrewarmDone     atomic.Pointer[chan struct{}]
	metadataPrewarmReady    chan struct{}
	metadataPrewarmGate     chan struct{}
	metadataPrewarmGateOnce *sync.Once
	metadataPrewarmProgress *store.PrewarmProgress
	restartBudget           *restartcpu.Budget
	capacityReadLatency     hostcapacity.Latency
	restartBudgetStop       context.CancelFunc
	storeMaintenance        *storeMaintenanceGate
	reanchorPacer           *whisperio.ClassicReanchorPacer
	reanchorSweep           *reanchorSweep

	quotaEstimateConfig atomic.Value // *Config, immutable estimator snapshot
	readPolicyConfig    atomic.Pointer[Config]
	quotaReloader       *quotaReloader
	metricStoreIndex    *metricIndexRefresher
	expirer             *metricExpirer
	expirationStats     *expirationStats
	storeRestoreDone    <-chan struct{}
	storeRestoreLoaded  <-chan struct{} // native copy waits for loading, not saved-history writeout
	inputLog            atomic.Pointer[inputlog.Log]
	copyInputSealed     bool
	restart             restartState
	restartMetrics      *restartMetrics
	inputLogMetricsOnce sync.Once
	inputLogCollector   *inputLogCollector
}

var registerPluginsOnce sync.Once

// New App instance
func New(configFilename string) *App {
	app := &App{
		ConfigFilename: configFilename,
		Config:         NewConfig(),
		PromRegistry:   prometheus.NewPedanticRegistry(),
		exit:           make(chan bool),
		restartMetrics: newRestartMetrics(),
	}

	// Register all receivers explicitly
	registerPluginsOnce.Do(func() {
		http_receiver.Register()
		kafka_receiver.Register()
		pubsub_receiver.Register()
		tcp_receiver.Register()
		udp_receiver.Register()
	})

	return app
}

// configure loads config from config file, schemas.conf, aggregation.conf
func (app *App) configure() error {
	cfg, err := loadConfig(app.ConfigFilename)
	if err != nil {
		return err
	}
	if app.v2 != nil {
		return errors.New("v2 runtime policy changes require restart")
	}
	if err := validateRuntimeProfiling(cfg); err != nil {
		return err
	}
	if err := validatePhaseCPU(cfg); err != nil {
		return err
	}
	if app.Cache != nil && cfg.PrometheusWritable() {
		return errors.New("writable Prometheus startup requires a restart")
	}
	if app.Cache != nil && cfg.PrometheusReadOnly() {
		return errors.New("prom-read-only startup requires a restart")
	}
	if app.Cache != nil && app.Config.graphiteReadConfig() != cfg.graphiteReadConfig() {
		return errors.New("native Graphite read configuration requires a restart")
	}
	if app.Cache != nil && app.Config.mirrorPath() != cfg.mirrorPath() {
		return errors.New("native Graphite mirror configuration requires a restart")
	}
	if app.Cache != nil && (cfg.GraphiteV2Enabled() || graphiteV2Path(app.Config) != graphiteV2Path(cfg)) {
		return errors.New("v2 configuration changes require restart")
	}
	if app.Cache != nil && storageSettingsChanged(app.Config, cfg) {
		return errors.New("storage and buckyd settings require a restart")
	}
	if app.Cache != nil {
		if err = inputLogReloadError(app.Config, cfg); err != nil {
			return err
		}
	}
	// Serialize publication with the file poller, which never takes app.Lock.
	if app.quotaReloader != nil {
		app.quotaReloader.mu.Lock()
		defer app.quotaReloader.mu.Unlock()
	}
	if app.Carbonserver != nil {
		if cfg.Carbonserver.QuotaUsageReportFrequency.Value() != app.Config.Carbonserver.QuotaUsageReportFrequency.Value() {
			return errors.New("changing quota-usage-report-frequency requires a restart")
		}
		if err := app.Carbonserver.ReloadQuotas(cfg.getCarbonserverQuotas(cfg.Carbonserver.QuotaUsageReportFrequency.Value())); err != nil {
			return err
		}
		app.quotaEstimateConfig.Store(cfg)
	}
	if app.MetricStore != nil {
		if err := app.MetricStore.ConfigureColdPack(coldPackOptions(cfg)); err != nil {
			return err
		}
	}
	if app.Carbonserver != nil {
		before, after := app.Config.Carbonserver, cfg.Carbonserver
		// Preserve warmed prefixes on unrelated reloads. In-flight requests may
		// finish in the old namespace when the policy changes.
		if before.QueryRangeCacheEnabled != after.QueryRangeCacheEnabled ||
			before.QueryRangeCacheSizeMB != after.QueryRangeCacheSizeMB ||
			before.QueryRangeCacheMutable.Value() != after.QueryRangeCacheMutable.Value() {
			if err := app.Carbonserver.SetQueryRangeCache(after.QueryRangeCacheEnabled, after.QueryRangeCacheSizeMB, after.QueryRangeCacheMutable.Value()); err != nil {
				return err
			}
		}
		app.Carbonserver.SetQueryCacheCanonicalKeys(after.QueryCacheCanonicalKeys)
	}
	// All fallible policy validation is complete. Join the old expiration
	// worker before publishing the new policy, so reload cannot leave deletes
	// running under an obsolete rule. ReloadConfig restarts it below.
	app.stopExpiration()
	app.Config = cfg
	app.completionConfig = cfg
	if app.configUnknownKeys != nil {
		app.configUnknownKeys.Set(float64(len(cfg.unknownKeys)))
	}
	app.readPolicyConfig.Store(cfg)
	if app.quotaReloader != nil {
		app.quotaReloader.configureLocked(cfg)
	}

	return nil
}

func loadConfig(filename string) (*Config, error) {
	cfg, err := ReadConfig(filename)
	if err != nil {
		return nil, err
	}
	cfg.incrementalMigrationComplete = completedIncrementalMigration(cfg)
	if err := validateStorageConfig(cfg); err != nil {
		return nil, err
	}
	if err := validateQuotaReloadConfig(cfg); err != nil {
		return nil, err
	}
	if _, err := cfg.Dump.cacheFormat(); err != nil {
		return nil, err
	}

	// carbon-cache prefix
	if hostname, err := os.Hostname(); err == nil {
		hostname = strings.ReplaceAll(hostname, ".", "_")
		cfg.Common.GraphPrefix = strings.ReplaceAll(cfg.Common.GraphPrefix, "{host}", hostname)
	} else {
		cfg.Common.GraphPrefix = strings.ReplaceAll(cfg.Common.GraphPrefix, "{host}", "localhost")
	}

	if err := loadWhisperConfig(cfg); err != nil {
		return nil, err
	}
	if err := loadExpirationConfig(cfg); err != nil {
		return nil, err
	}
	if err := validateCacheConfig(cfg); err != nil {
		return nil, err
	}
	if err := validateMetricEndpoint(cfg); err != nil {
		return nil, err
	}
	if err := validateStorageConfig(cfg); err != nil {
		return nil, err
	}
	if err := validateInputLogConfig(cfg); err != nil {
		return nil, err
	}
	if err := cfg.Tcp.ValidateHandoffReadAhead(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func loadWhisperConfig(cfg *Config) error {
	var err error
	if cfg.Whisper.Enabled {
		cfg.Whisper.Schemas, err = persister.ReadWhisperSchemas(cfg.Whisper.SchemasFilename)
		if err != nil {
			return err
		}

		if cfg.Whisper.QuotasFilename != "" {
			cfg.Whisper.Quotas, err = persister.ReadWhisperQuotas(cfg.Whisper.QuotasFilename)
			if err != nil {
				return err
			}
		}

		if cfg.Whisper.AggregationFilename != "" {
			cfg.Whisper.Aggregation, err = persister.ReadWhisperAggregation(cfg.Whisper.AggregationFilename)
			if err != nil {
				return err
			}
		} else {
			cfg.Whisper.Aggregation = persister.NewWhisperAggregation()
		}

		if cfg.Whisper.OutOfOrder && (cfg.Whisper.StorageBackend == "files" || cfg.Whisper.StoreMirrorFiles) {
			return validateOutOfOrderConfig(cfg)
		}
	}
	return nil
}

func validateOutOfOrderConfig(cfg *Config) error {
	// the uncompressed format already writes points in any order
	if !cfg.Whisper.Compressed && !cfg.Whisper.Schemas.AnyCompressed() {
		return fmt.Errorf("whisper.out-of-order requires whisper.compressed, or a schema with compressed = true")
	}
	if cfg.Whisper.OutOfOrderCompactRate <= 0 {
		return fmt.Errorf("whisper.out-of-order-compact-rate must be positive, got %d", cfg.Whisper.OutOfOrderCompactRate)
	}
	if cfg.Whisper.OutOfOrderCompactMinPoints < 0 {
		return fmt.Errorf("whisper.out-of-order-compact-min-points must not be negative")
	}
	if cfg.Whisper.OutOfOrderCompactMinPoints > 0 &&
		(cfg.Whisper.OutOfOrderCompactMaxPointAge.Value() <= 0 || cfg.Whisper.OutOfOrderCompactRetentionMargin.Value() <= 0) {
		return fmt.Errorf("point-based out-of-order compaction requires positive max-point-age and retention-margin")
	}
	if cfg.Whisper.OutOfOrderCompactMinPoints == 0 && cfg.Whisper.OutOfOrderCompactThreshold <= 0 {
		return fmt.Errorf("whisper.out-of-order-compact-threshold must be positive, got %d", cfg.Whisper.OutOfOrderCompactThreshold)
	}
	return nil
}

func validateCacheConfig(cfg *Config) error {
	if !(cfg.Cache.WriteStrategy == "max" ||
		cfg.Cache.WriteStrategy == "sorted" ||
		cfg.Cache.WriteStrategy == "noop" ||
		cfg.Cache.WriteStrategy == "lexical") {
		return fmt.Errorf("go-carbon supports only \"max\", \"sorted\", \"noop\" or \"lexical\" write-strategy")
	}

	if cfg.Cache.WriteoutMinPoints < 0 || cfg.Cache.WriteoutMaxDelay.Value() < 0 ||
		(cfg.Cache.WriteoutMinPoints == 0) != (cfg.Cache.WriteoutMaxDelay.Value() == 0) {
		return fmt.Errorf("cache.writeout-min-points and cache.writeout-max-delay must both be positive or both zero")
	}
	if !(cfg.Cache.WriteoutSpread >= 0 && cfg.Cache.WriteoutSpread <= 0.5) {
		return fmt.Errorf("cache.writeout-max-delay-spread must be within [0, 0.5]")
	}
	if cfg.Whisper.MaxUpdatesPerSecond < -1 || cfg.Whisper.MaxUpdatesPerSecondAutoMin < 1 ||
		cfg.Whisper.MaxUpdatesPerSecondAutoMax < -1 ||
		cfg.Whisper.MaxUpdatesPerSecondAutoMax > 0 && cfg.Whisper.MaxUpdatesPerSecondAutoMax < cfg.Whisper.MaxUpdatesPerSecondAutoMin {
		return fmt.Errorf("whisper update rate must be -1, zero or positive; auto-min must be positive and auto-max -1 (capacity), zero (unlimited) or at least auto-min")
	}
	if cfg.Whisper.MaxUpdatesPerSecond == -1 && cfg.Cache.WriteoutMaxDelay.Value() <= 0 {
		return fmt.Errorf("automatic writeout rate requires cache.writeout-max-delay")
	}

	return nil
}

func validateMetricEndpoint(cfg *Config) error {
	if cfg.Common.MetricEndpoint == "" {
		cfg.Common.MetricEndpoint = MetricEndpointLocal
	}

	if cfg.Common.MetricEndpoint != MetricEndpointLocal {
		u, err := url.Parse(cfg.Common.MetricEndpoint)

		if err != nil {
			return fmt.Errorf("common.metric-endpoint parse error: %s", err.Error())
		}

		if u.Scheme != "tcp" && u.Scheme != "udp" {
			return fmt.Errorf("common.metric-endpoint supports only tcp and udp protocols. %#v is unsupported", u.Scheme)
		}
	}

	return nil
}

// ParseConfig loads config from config file, schemas.conf, aggregation.conf
func (app *App) ParseConfig() error {
	app.Lock()
	defer app.Unlock()

	err := app.configure()

	if app.PromRegisterer == nil {
		app.PromRegisterer = prometheus.WrapRegistererWith(
			prometheus.Labels(app.Config.Prometheus.Labels),
			app.PromRegistry,
		)
	}
	if app.configUnknownKeys == nil {
		app.configUnknownKeys = prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "config_unknown_keys",
			Help: "Unknown TOML keys in the currently loaded configuration.",
		})
		app.PromRegisterer.MustRegister(app.configUnknownKeys, handoff.InputCloseMetrics(), runtimeWaitCollector{})
	}
	app.configUnknownKeys.Set(float64(len(app.Config.unknownKeys)))

	return err
}

// ReloadConfig reloads some settings from config
func (app *App) ReloadConfig() error {
	app.migrationLifecycle.Lock()
	defer app.migrationLifecycle.Unlock()
	app.stopLiveStoreMigration()
	app.Lock()
	defer app.Unlock()
	if app.Config.GraphiteV2Enabled() {
		return errors.New("v2 configuration is restart-only")
	}
	defer app.startLiveStoreMigration()
	if app.Config.PrometheusWritable() {
		return app.reloadV2PromWriteLimits()
	}
	if app.Config.PrometheusReadOnly() {
		return errors.New("prom-read-only configuration requires a restart")
	}
	if app.copyInputSealed || app.Buckyd != nil && app.Buckyd.StoreCopyActive() {
		return errors.New("configuration reload is fenced by whole-store copy; sealed input requires a restart")
	}

	previousConfig := app.Config
	var err error
	if err = app.configure(); err != nil {
		return err
	}

	runtime.GOMAXPROCS(app.Config.Common.MaxCPU)
	app.applyRuntimeProfiling()
	app.applyMallocTrim()
	if err = app.reloadPhaseCPU(); err != nil {
		return err
	}

	if app.MetricStore != nil {
		if err = app.MetricStore.SetReadConcurrency(app.Config.Whisper.StoreReadConcurrency); err != nil {
			return err
		}
		if err = app.MetricStore.SetBlockLoadConcurrency(app.Config.Whisper.StoreBlockLoadConcurrency); err != nil {
			return err
		}
		zapwriter.Logger("storage").Info("shared store block load concurrency reloaded",
			zap.Int("configured", app.Config.Whisper.StoreBlockLoadConcurrency),
			zap.Int64("effective", app.MetricStore.BlockLoadConcurrency()))
		// Compaction concurrency and pacing trade background store work
		// against foreground flushes, so they are tuned on a live host.
		if err = app.MetricStore.SetCompactionWorkers(storeCompactionWorkers(app.Config.Whisper.StoreCompactionWorkers, runtime.NumCPU())); err != nil {
			return err
		}
		if err = app.MetricStore.SetCompactionRate(app.Config.Whisper.StoreCompactionRate); err != nil {
			return err
		}
		if err = app.MetricStore.SetCompactionHeadroom(app.Config.Whisper.StoreCompactionHeadroom); err != nil {
			return err
		}
		if err = app.MetricStore.SetCompactionWarmup(app.Config.Whisper.StoreCompactionWarmup.Value()); err != nil {
			return err
		}
		app.MetricStore.SetCompactionDebtBypass(app.Config.Whisper.StoreCompactionDebtBypass)
		if err = app.MetricStore.SetFlushRate(app.Config.Whisper.StoreFlushRate); err != nil {
			return err
		}
		if err = app.MetricStore.SetRelayoutLimits(uint64(app.Config.Whisper.StoreTimeBucketsRelayoutMinFree), uint64(app.Config.Whisper.StoreTimeBucketsRelayoutMaxDebt)); err != nil {
			return err
		}
		if err = app.MetricStore.SetRelayoutReclaimBytes(uint64(app.Config.Whisper.StoreTimeBucketsRelayoutReclaimBytes)); err != nil {
			return err
		}
		if rate := app.Config.Whisper.StoreTimeBucketsRelayoutRate; rate > 0 {
			if err = app.MetricStore.SetRelayoutRate(rate); err != nil {
				return err
			}
		}
		// The update read path switches for subsequent updates, so the two
		// paths can be compared on a live host without a restart.
		app.MetricStore.SetUpdatePointLookups(app.Config.Whisper.StoreUpdatePointLookups)
	}

	// Publishing identical cache settings invalidates deadline summaries and
	// rebuilding an unchanged bloom filter discards its history. Preserve both
	// on unrelated reloads, as well as preserving the writer pool below.
	// A reload re-derives an automatic max-size from total memory and the
	// cache's measured bytes per point.
	app.resolveCacheLimit(app.Config, app.Cache)
	before, after := previousConfig.Cache, app.Config.Cache
	if before.MaxSize != after.MaxSize {
		app.Cache.SetMaxSize(after.MaxSize)
	}
	if before.MaxBytes != after.MaxBytes {
		app.Cache.SetMaxBytes(after.MaxBytes)
	}
	store.SetStatePacking(app.Config.Whisper.StoreMetadataCachePack)
	app.heartbeatCacheMax.Store(int64(after.MaxSize))
	if before.WriteStrategy != after.WriteStrategy {
		app.Cache.SetWriteStrategy(after.WriteStrategy)
	}
	if previousConfig.Tags.Enabled != app.Config.Tags.Enabled {
		app.Cache.SetTagsEnabled(app.Config.Tags.Enabled)
	}
	if before.BloomSize != after.BloomSize {
		app.Cache.SetBloomSize(after.BloomSize)
	}
	if before.WriteoutScanYield != after.WriteoutScanYield {
		app.Cache.SetWriteoutScanYield(after.WriteoutScanYield)
	}
	if before.WriteoutMinPoints != after.WriteoutMinPoints || before.WriteoutMaxDelay != after.WriteoutMaxDelay {
		if err := app.Cache.SetWriteoutBatching(after.WriteoutMinPoints, after.WriteoutMaxDelay.Value()); err != nil {
			return err
		}
	}
	if before.WriteoutSpread != after.WriteoutSpread {
		if err := app.Cache.SetWriteoutSpread(after.WriteoutSpread); err != nil {
			return err
		}
	}
	if before.WriteoutRestoreSpread != after.WriteoutRestoreSpread {
		app.Cache.SetWriteoutRestoreSpread(after.WriteoutRestoreSpread)
	}
	if before.WriteoutSparseSpread != after.WriteoutSparseSpread {
		app.Cache.SetWriteoutSparseSpread(after.WriteoutSparseSpread)
	}
	if before.WriteoutStartupSpread != after.WriteoutStartupSpread {
		app.Cache.SetWriteoutStartupSpread(after.WriteoutStartupSpread)
	}
	app.Cache.SetWriteoutPacing(app.Config.Whisper.MaxUpdatesPerSecond == -1)

	if err = app.reloadPersister(previousConfig); err != nil {
		return err
	}
	app.startExpiration()

	if app.Collector != nil {
		app.Collector.Stop()
		app.Collector = nil
	}

	app.Collector = NewCollector(app)

	if app.Buckyd != nil {
		app.Buckyd.SetTransferMaxCompactionDebt(app.Config.Buckyd.TransferMaxCompactionDebt)
		app.Buckyd.SetMaxTransfers(app.Config.Buckyd.MaxTransfers)
		app.Buckyd.SetTransferSources(app.Config.Buckyd.TransferSources)
	}
	return nil
}

// stopListeners stops input and then starts draining reads. The caller must wait for
// the returned channel before exiting or closing storage used by active reads.
// Assumes we are holding app.Lock().
func (app *App) stopListeners() <-chan struct{} {
	if app.Buckyd != nil {
		app.Buckyd.CancelTransfers()
	}
	app.stopInputListeners()
	return app.stopReadListeners()
}

// Keep reads available while receivers and other input cleanup finish.
// Assumes we are holding app.Lock().
func (app *App) stopInputListeners() {
	if app.v2 != nil {
		app.v2.stopIntake()
	}
	if app.SocketStats != nil {
		app.SocketStats.Stop()
		if app.PromRegisterer != nil {
			app.PromRegisterer.Unregister(app.SocketStats)
		}
		app.SocketStats = nil
	}
	logger := zapwriter.Logger("app")
	if app.Receivers != nil {
		for i := 0; i < len(app.Receivers); i++ {
			app.Receivers[i].Stop()
			logger.Debug("receiver stopped", zap.String("name", app.Receivers[i].Name))
		}
		app.Receivers = nil
	}
	if app.FlushTraces != nil {
		app.FlushTraces()
		logger.Debug("traces flushed")
	}
}

// Assumes we are holding app.Lock().
func (app *App) stopReadListeners() <-chan struct{} {
	logger := zapwriter.Logger("app")
	readsStopped := make(chan struct{})
	app.stopExpiration()
	app.stopReanchorSweep()
	if app.quotaReloader != nil {
		app.quotaReloader.close()
		app.quotaReloader = nil
	}

	if app.Api != nil {
		app.Api.Stop()
		app.Api = nil
		logger.Debug("api stopped")
	}

	if app.CarbonLink != nil {
		app.CarbonLink.Stop()
		app.CarbonLink = nil
		logger.Debug("carbonlink stopped")
	}

	// Finish transfers and the catalog scan worker before closing the index.
	if app.Buckyd != nil {
		if err := app.Buckyd.Stop(); err != nil {
			logger.Error("stop buckyd", zap.Error(err))
		}
		app.Buckyd = nil
	}
	if app.metricStoreIndex != nil {
		app.metricStoreIndex.close()
		app.metricStoreIndex = nil
	}
	if app.Carbonserver != nil {
		carbonserver := app.Carbonserver
		go func() {
			defer close(readsStopped)
			if err := carbonserver.Stop(); err != nil {
				logger.Error("stop carbonserver", zap.Error(err))
			}
			logger.Debug("carbonserver stopped")
		}()
		app.Carbonserver = nil
	} else {
		close(readsStopped)
	}
	return readsStopped
}

func (app *App) stopAll() {
	if app.promReadMemory != nil {
		app.PromRegisterer.Unregister(app.promReadMemory)
		app.promReadMemory = nil
	}
	if app.promSelectMemory != nil {
		app.PromRegisterer.Unregister(app.promSelectMemory)
		app.promSelectMemory = nil
	}
	app.stopV2PromWritable()
	if app.restartBudgetStop != nil {
		app.restartBudgetStop()
		app.restartBudgetStop = nil
	}
	if app.MetricStore != nil {
		app.MetricStore.StopCompactionPacing()
	}
	if app.startupInput != nil {
		app.startupInput.pauseReplay()
	}
	app.stopPendingRecovery()
	app.stopHeartbeat()
	app.stopMallocTrim()
	app.stopPhaseCPU()
	if app.inheritedInput != nil {
		app.inheritedInput.Close()
		app.inheritedInput = nil
	}
	if app.inputClaim != nil {
		_ = app.inputClaim.Close()
		app.inputClaim = nil
	}
	if app.handoffClaim != nil {
		_ = app.handoffClaim.Close()
		app.handoffClaim = nil
	}
	if app.Cache != nil {
		_ = app.Cache.SetWriteoutBatching(0, 0)
	}
	<-app.stopListeners()
	if err := app.closeV2(); err != nil {
		zapwriter.Logger("v2").Error("v2 store shutdown failed", zap.Error(err))
	}
	app.stopV2Metrics()
	if app.v2Graphite != nil {
		if err := app.v2Graphite.close(); err != nil {
			zapwriter.Logger("app").Error("close native Graphite archive", zap.Error(err))
		}
		app.v2Graphite = nil
	}
	if app.startupInput != nil {
		if err := app.startupInput.close(); err != nil {
			zapwriter.Logger("app").Error("startup input capture failed", zap.Error(err))
		}
		if app.startupInput.inherited != nil {
			closeTCPHandoff(app.startupInput.inherited)
		}
		app.startupInput = nil
	}
	app.closeInputLog()

	logger := zapwriter.Logger("app")

	if app.Persister != nil {
		app.Persister.Stop()
		app.Persister = nil
		logger.Debug("persister stopped")
	}

	if app.Tags != nil {
		app.Tags.Stop()
		app.Tags = nil
		logger.Debug("tags stopped")
	}

	if app.restartBudget != nil {
		app.restartBudget.SetDrain(nil)
	}
	if app.Cache != nil {
		app.Cache.Stop()
		app.Cache = nil
		logger.Debug("cache stopped")
	}

	if app.Collector != nil {
		app.Collector.Stop()
		app.Collector = nil
		logger.Debug("collector stopped")
	}
	if app.v2Mirror != nil {
		app.stopV2Mirror()
	}
	if app.MetricStore != nil {
		if err := app.closeMetricStore(); err != nil {
			logger.Error("close shared storage", zap.Error(err))
		}
		app.mirrorState = nil
	}

	if app.exit != nil {
		close(app.exit)
		app.exit = nil
		logger.Debug("close(exit)")
	}
}

// Stop force stop all components
func (app *App) Stop() {
	app.migrationLifecycle.Lock()
	defer app.migrationLifecycle.Unlock()
	app.stopLiveStoreMigration()
	app.Lock()
	defer app.Unlock()
	app.stopAll()
}

func (app *App) startTags() {
	if app.Config.Tags.Enabled {
		app.Tags = tags.New(&tags.Options{
			LocalPath:           app.Config.Tags.LocalDir,
			TagDB:               app.Config.Tags.TagDB,
			TagDBTimeout:        app.Config.Tags.TagDBTimeout.Value(),
			TagDBChunkSize:      app.Config.Tags.TagDBChunkSize,
			TagDBUpdateInterval: app.Config.Tags.TagDBUpdateInterval,
		})
	}

}

func (app *App) newPersister() (*persister.Whisper, error) {
	p := persister.NewWhisper(
		app.Config.Whisper.DataDir,
		app.Config.Whisper.Schemas,
		app.Config.Whisper.Aggregation,
		app.Cache.WriteoutQueue().Get,
		app.Cache.PopNotConfirmed,
		app.Cache.Confirm,
		app.Cache.Pop,
	)
	p.SetWriteoutBatchReceiver(app.Cache.WriteoutQueue().TryGet)
	p.SetStoreUpdateBatchSize(app.Config.Whisper.StoreUpdateBatchSize)
	p.SetRequeue(app.Cache.Requeue)
	p.SetBacklogged(app.Cache.Backlogged)
	p.SetRecovering(app.Cache.Recovering)
	ready := app.Cache.WriteoutReady
	if pacer := app.reanchorPacer; pacer != nil {
		// Leave a metric waiting for a paced re-anchor in the cache instead of
		// retrying a write that can only defer again.
		ready = func(metric string) bool { return !pacer.Holding(metric) && app.Cache.WriteoutReady(metric) }
	}
	p.SetWriteoutReady(ready)
	if app.MetricStore != nil {
		p.SetMetricStore(app.MetricStore)
		if app.legacyWhisperDisabled.Load() {
			p.SetIncrementalMigrationComplete()
		}
		if app.Config.Whisper.StoreIncrementalMigration {
			if err := p.SetIncrementalMigration(app.MetricStore, sharedStorePath(app.Config)); err != nil {
				return nil, err
			}
			if err := p.SetIncrementalMigrationArchive(app.Config.Whisper.StoreMigrationArchiveDir); err != nil {
				return nil, err
			}
		}
		p.SetMirrorFiles(app.Config.Whisper.StoreMirrorFiles)
		p.SetMirrorImportMissing(app.Config.Whisper.StoreLiveMigration && !app.sharedStoreReads.Load())
		if app.Config.Whisper.StoreMirrorFiles {
			if app.mirrorState == nil {
				app.mirrorState = &persister.MirrorState{ScratchDir: sharedStorePath(app.Config)}
			}
			p.SetMirrorState(app.mirrorState)
		}
	}
	p.SetMaxUpdatesPerSecond(app.Config.Whisper.MaxUpdatesPerSecond)
	p.SetAutoUpdateRate(func() cache.WriteoutState {
		state := app.Cache.WriteoutState()
		if log := app.inputLog.Load(); log != nil {
			state.OldestAge = max(state.OldestAge, log.Metrics().OldestUnpersisted)
		}
		return state
	}, app.Config.Whisper.MaxUpdatesPerSecondAutoMin, app.Config.Whisper.MaxUpdatesPerSecondAutoMax)
	app.configureAutoCapacity(p)
	p.SetSparse(app.Config.Whisper.Sparse)
	p.SetFLock(app.Config.Whisper.FLock)
	p.SetCompressed(app.Config.Whisper.Compressed)
	p.SetRemoveEmptyFile(app.Config.Whisper.RemoveEmptyFile)
	p.SetWorkers(app.Config.Whisper.Workers)
	p.SetHashFilenames(app.Config.Whisper.HashFilenames)
	if app.Tags != nil {
		p.SetTagsEnabled(true)
		p.SetTaggedFn(app.Tags.Add)
	}

	if cfg := app.Config.Whisper; cfg.OnlineMigration {
		scope := strings.Split(strings.TrimSpace(cfg.OnlineMigrationGlobalScope), ",")
		p.EnableOnlineMigration(cfg.OnlineMigrationRate, scope)
	}

	if cfg := app.Config.Whisper; cfg.OutOfOrder {
		p.EnableOutOfOrder(cfg.OutOfOrderCompactRate, cfg.OutOfOrderCompactThreshold)
		p.SetOutOfOrderCompactionPolicy(cfg.OutOfOrderCompactMinPoints,
			cfg.OutOfOrderCompactMaxPointAge.Value(), cfg.OutOfOrderCompactRetentionMargin.Value())
	}

	return p, nil
}

func (app *App) configurePersisterIO(p *persister.Whisper) {
	if app.Config.Whisper.StoreIncrementalMigration {
		slots := app.Config.Whisper.StoreMigrationIOSlots
		if slots == 0 {
			slots = defaultConversionIOSlots
		}
		p.SetConversionIOSlots(slots)
		delay := time.Duration(0)
		if d := app.Config.Whisper.StoreMigrationReclaimDelay; d != nil {
			delay = d.Value()
		}
		p.SetDeferredReclaim(delay)
	}
}

func (app *App) startPersister() error {
	if app.Tags == nil {
		app.startTags()
	}
	if !app.Config.Whisper.Enabled {
		return nil
	}
	p, err := app.newPersister()
	if err != nil {
		return err
	}
	app.configurePersisterIO(p)
	if app.Config.Prometheus.Enabled {
		p.InitPrometheus(app.PromRegisterer)
	}

	app.Cache.SetRestartOrder(nil)
	app.setMetadataPrewarmGate(p)
	app.Cache.SetRestartWarmFirst(nil, nil, nil)
	if app.MetricStore != nil && app.restartBudget != nil && app.Config.Whisper.StoreMetadataCachePrewarm && app.Config.Whisper.StoreMetadataCacheSize > 0 && metadataWarmFirst(app.Config.Whisper) {
		app.Cache.SetRestartWarmFirst(app.MetricStore.MetadataCached, app.restartBudget.WaitPrefetch, app.restartBudget.EndPrefetch)
	}
	if err := p.Start(); err != nil {
		p.Stop()
		return err
	}
	app.Persister = p
	return nil
}

// Start starts the application.
func (app *App) Start() error {
	return app.StartContext(context.Background())
}

// StartContext starts the application with a cancellable Prometheus owner open.
func (app *App) StartContext(ctx context.Context) (err error) {
	app.migrationLifecycle.Lock()
	defer app.migrationLifecycle.Unlock()
	app.Lock()
	defer app.Unlock()

	defer func() {
		if err != nil {
			app.stopAll()
		}
	}()

	conf := app.Config
	if err = validateV2Config(conf); err != nil {
		return err
	}
	if conf.GraphiteV2Enabled() {
		return app.startV2()
	}
	if graphiteV2Path(conf) != "" {
		entries, e := os.ReadDir(conf.V2.Path)
		if e != nil && !os.IsNotExist(e) {
			return e
		}
		if len(entries) > 0 {
			return errors.New("classic-only startup would hide retained v2 history; use v2.mode=shadow during a dual-write hold, or restore and verify classic after v2-only")
		}
	}
	// ParseConfig already took this snapshot. Embedded callers may supply or
	// clone Config directly; snapshot their receipt before source validation.
	if app.completionConfig != conf {
		conf.incrementalMigrationComplete = completedIncrementalMigration(conf)
	}
	app.completionConfig = nil
	conf.incrementalMigrationComplete = conf.incrementalMigrationComplete || app.legacyWhisperDisabled.Load()
	if err = validateRuntimeProfiling(conf); err != nil {
		return err
	}
	if err = app.startPhaseCPU(); err != nil {
		return err
	}
	if err = validateStorageConfig(conf); err != nil {
		return err
	}
	if err = validateQuotaReloadConfig(conf); err != nil {
		return err
	}
	if err = validateInputLogConfig(conf); err != nil {
		return err
	}

	runtime.GOMAXPROCS(conf.Common.MaxCPU)
	conf.applyMemoryBudget()
	app.startPromReadMemoryBudget()
	app.applyRuntimeProfiling()
	app.applyMallocTrim()
	if conf.PrometheusWritable() {
		return app.startV2PromWritable(ctx)
	}
	if conf.PrometheusReadOnly() {
		return app.startV2PromReadOnly()
	}
	if native := conf.graphiteReadConfig(); native.GraphiteRead {
		app.v2Graphite, err = openV2GraphiteRead(native.GraphitePath)
		if err != nil {
			return err
		}
		if err = app.startV2Metrics(app.v2Graphite.owner.Observation().Snapshot, app.v2Graphite.reader); err != nil {
			return err
		}
	}
	if conf.Dump.Enabled && conf.Dump.Path != "" {
		storeRoot := ""
		if conf.Whisper.Enabled && conf.Whisper.StorageBackend == "pebble-chunk" {
			storeRoot = sharedStorePath(conf)
		}
		if err = recovery.FinishRetirement(conf.Dump.Path, storeRoot); err != nil {
			return fmt.Errorf("finish checkpoint retirement: %w", err)
		}
	}
	app.beginRestart()
	app.inputTailOffsets = nil
	app.startupCapturedPoints = 0
	app.startupCaptureState.Store(app.startupInput)
	app.startupInputPauseAt = time.Time{}
	if err = app.startStartupInput(); err != nil {
		return err
	}
	// Verifying a large checkpoint takes seconds; do it while storage opens.
	app.startCheckpointOpen()
	defer app.discardCheckpointOpen()
	// Every phase of a start delays reads or input; log where it goes.
	var phases []zap.Field
	phaseStart := time.Now()
	lap := func(name string) {
		now := time.Now()
		phases = append(phases, zap.Duration(name, now.Sub(phaseStart)))
		phaseStart = now
	}

	core, err := app.startStorage()
	if err != nil {
		return err
	}

	app.startHeartbeat(core)
	lap("storage")
	if err = app.startAPI(core); err != nil {
		return err
	}
	if err = app.startPersister(); err != nil {
		return err
	}
	lap("persister")
	restoreBeforeReceivers := conf.Dump.Enabled && conf.Whisper.Enabled &&
		(conf.Whisper.Compressed || conf.Whisper.Schemas.AnyCompressed())
	newMetricsQueue := app.storeHandoffMetrics
	readsStarted := app.storeHandoffReady
	if !readsStarted {
		newMetricsQueue, err = app.configureCarbonserver(core)
		if err != nil {
			return err
		}
	}
	// Live input cannot advance compressed block watermarks before old history
	// drains. A validated checkpoint can serve reads throughout that drain.
	pendingReads := false
	lap("carbonserver")
	if restoreBeforeReceivers && !readsStarted {
		if pendingReads, err = app.restoreWithPendingReads(core, newMetricsQueue); err != nil {
			return err
		}
	}
	lap("pending_checkpoint")
	// A validated checkpoint's tail precedes the newer continuous log. Keep
	// both ahead of live sinks; ordered legacy restoration retains its own order.
	if app.pendingDone == nil {
		if err = app.replayInputLog(core); err != nil {
			return err
		}
	}
	lap("input_log_replay")
	if restoreBeforeReceivers && !readsStarted && !pendingReads {
		app.restoreBeforeReceivers(core)
	}

	lap("ordered_restore")
	readsStarted = readsStarted || pendingReads
	if !readsStarted {
		if err = app.listenCarbonserver(core, newMetricsQueue); err != nil {
			return err
		}
	}
	lap("listen")
	if !app.storeHandoffInputStarted {
		if err = app.startReceivers(core); err != nil {
			return err
		}
	}
	lap("receivers")
	if app.v2Graphite != nil {
		if err = app.v2Graphite.listen(conf.V2.GraphiteListen); err != nil {
			return err
		}
	}
	// Early inherited input can update the validated cache while Pebble opens.
	// Background checkpoint persistence must wait for the ordinary persister.
	if app.pendingInputReady != nil {
		close(app.pendingInputReady)
		app.pendingInputReady = nil
	}
	if err = app.startCarbonlink(core); err != nil {
		return err
	}
	if err = app.startBackgroundWorkers(core, restoreBeforeReceivers); err != nil {
		return err
	}
	app.heartbeatReady()
	lap("background")
	zapwriter.Logger("app").Info("start phases", append(phases, zap.Duration("since_process_start", time.Since(processStarted)))...)
	app.finishRestart()
	return nil
}

func (app *App) startBackgroundWorkers(core *cache.Cache, restoreBeforeReceivers bool) error {
	// Receivers and inherited input are ready before metadata scanning runs.
	close(app.metadataPrewarmReady)
	conf := app.Config
	if conf.Dump.Enabled && !restoreBeforeReceivers {
		restored := make(chan struct{})
		app.storeRestoreDone = restored
		app.storeRestoreLoaded = restored
		db := app.MetricStore
		ready, warmed, progress, budget := app.metadataPrewarmReady, app.metadataPrewarmComplete(), app.metadataPrewarmProgress, app.restartBudget
		go func() {
			defer close(restored)
			app.Restore(core.AddRestored, conf.Dump.Path, conf.Dump.RestorePerSecond)
			if done := startMetadataPrewarm(db, conf.Whisper, "restored dump", core.MetricNames(), ready, progress, warmed, budget); done != nil {
				app.metadataPrewarmDone.Store(&done)
			}
		}()
	}
	if !conf.Dump.Enabled && app.metadataPrewarmDone.Load() == nil {
		app.startMetadataPrewarm("catalog", core.MetricNames())
	}
	if app.restartBudget != nil {
		app.restartBudget.SetDrain(restartDrainState(core, app.storeRestoreDone))
		app.restartBudget.SetHistoryState(restartHistoryState(core, app.storeRestoreDone))
	}
	if app.MetricStore != nil && app.Carbonserver != nil && !conf.Whisper.StoreMirrorFiles && !conf.Whisper.StoreIncrementalMigration {
		app.metricStoreIndex = startMetricIndexRefresher(app.Carbonserver, metricStoreIndexRefreshInterval)
	} else if app.MetricStore != nil && app.Carbonserver != nil && conf.Whisper.StoreIncrementalMigration && conf.Buckyd.Enabled {
		// Management changes must refresh the union of remaining source files
		// and the shared catalog, rather than hiding unconverted metrics.
		app.metricStoreIndex = startFileIndexRefresher(app.Carbonserver, metricStoreIndexRefreshInterval)
	}
	if err := app.startBuckyd(); err != nil {
		return err
	}
	app.applyRuntimeProfiling()
	app.startExpiration()
	app.startReanchorSweep()
	app.startSocketStats()
	app.Collector = NewCollector(app)
	if app.Carbonserver != nil {
		app.quotaReloader = startQuotaReloader(app.Config, app.Carbonserver)
	}
	app.startLiveStoreMigration()
	return nil
}

func (app *App) startStorage() (core *cache.Cache, err error) {
	conf := app.Config
	app.sharedStoreReads.Store(!conf.Whisper.StoreLiveMigration)
	app.storeRestoreDone = nil
	app.storeRestoreLoaded = nil
	app.storeHandoffReady = false
	app.storeHandoffMetrics = nil
	app.storeHandoffInputStarted = false
	app.metadataPrewarmDone.Store(nil)
	app.metadataPrewarmReady = make(chan struct{})
	app.metadataPrewarmGate = make(chan struct{})
	app.metadataPrewarmGateOnce = new(sync.Once)
	app.metadataPrewarmProgress = new(store.PrewarmProgress)
	if app.restartBudgetStop != nil {
		app.restartBudgetStop()
		app.restartBudgetStop = nil
	}
	app.restartBudget = nil
	app.storeMaintenance = nil
	if conf.Whisper.StoreMetadataCachePrewarm && conf.Whisper.StoreMetadataCacheSize > 0 {
		ctx, cancel := context.WithCancel(context.Background())
		app.restartBudget = restartcpu.Start(ctx, filepath.Join(sharedStorePath(conf), "restart-cpu.json"), conf.Whisper.StoreMetadataCachePrewarmCPUCores, conf.Whisper.StoreRestartCPUHeadroom)
		if app.PromRegisterer != nil {
			app.restartBudget.InitPrometheus(app.PromRegisterer)
		}
		app.storeMaintenance = newStoreMaintenanceGate(app.metadataPrewarmGate, app.restartBudget.Active, storeMaintenanceMaxWait)
		budget := app.restartBudget
		app.restartBudgetStop = func() {
			cancel()
			if err := budget.Stop(); err != nil {
				zapwriter.Logger("storage").Warn("restart CPU history save failed", zap.Error(err))
			}
		}
		zapwriter.Logger("storage").Info("restart CPU allowance", zap.String("source", budget.Source()), zap.Float64("headroom", conf.Whisper.StoreRestartCPUHeadroom), zap.Float64("cores", budget.Cores()))
		if budget.Source() == "fallback" && conf.Whisper.StoreMetadataCachePrewarmCPUCores == 0 {
			zapwriter.Logger("storage").Warn("restart CPU history unavailable; using conservative allowance; configure store-metadata-cache-prewarm-cpu-cores for busy processes", zap.Float64("cores", app.restartBudget.Cores()))
		}
	}
	core = cache.New()
	if path := conf.mirrorPath(); path != "" {
		mirror := newShadowMirror()
		if err := app.startV2Metrics(mirror.observation, nil); err != nil {
			return nil, err
		}
		if app.PromRegisterer != nil {
			if err := app.PromRegisterer.Register(mirror); err != nil {
				return nil, fmt.Errorf("register native Graphite shadow metrics: %w", err)
			}
			mirror.registered = true
		}
		core.SetAdmissionObserver(mirror.offer)
		app.v2Mirror = mirror
		go mirror.run(path)
	}
	app.resolveCacheLimit(conf, nil)
	app.registerCacheLimitMetrics()
	core.SetMaxSize(conf.Cache.MaxSize)
	core.SetMaxBytes(conf.Cache.MaxBytes)
	if runtime.GOOS == "linux" {
		core.SetRecoveryMemory(hostcapacity.ReadMemory)
	}
	store.SetStatePacking(conf.Whisper.StoreMetadataCachePack)
	core.SetWriteStrategy(conf.Cache.WriteStrategy)
	core.SetTagsEnabled(conf.Tags.Enabled)
	core.SetBloomSize(conf.Cache.BloomSize)
	if err = core.SetWriteoutBatching(conf.Cache.WriteoutMinPoints, conf.Cache.WriteoutMaxDelay.Value()); err != nil {
		return nil, err
	}
	if err = core.SetWriteoutSpread(conf.Cache.WriteoutSpread); err != nil {
		return nil, err
	}
	core.SetWriteoutScanYield(conf.Cache.WriteoutScanYield)
	core.SetWriteoutRestoreSpread(conf.Cache.WriteoutRestoreSpread)
	core.SetWriteoutSparseSpread(conf.Cache.WriteoutSparseSpread)
	core.SetWriteoutStartupSpread(conf.Cache.WriteoutStartupSpread)
	core.SetWriteoutPacing(conf.Whisper.MaxUpdatesPerSecond == -1)
	app.pauseMetadataPrewarmWriteout(core)

	app.Cache = core
	if err = app.openInputLog(core); err != nil {
		return nil, err
	}
	if conf.Whisper.StorageBackend == "pebble-chunk" {
		if err := checkStoreStartup(conf); err != nil {
			return nil, err
		}
		app.legacyWhisperDisabled.Store(conf.incrementalMigrationComplete)
		incrementalSource := ""
		var continuation store.ContinuationCodec
		if conf.Whisper.StoreIncrementalMigration {
			incrementalSource = conf.Whisper.DataDir
			maxDefer := 30 * time.Minute
			if d := conf.Whisper.StoreClassicReanchorMaxDefer; d != nil {
				maxDefer = d.Value()
			}
			app.reanchorPacer = whisperio.NewClassicReanchorPacer(conf.Whisper.StoreClassicReanchorRate, maxDefer)
			continuation = &whisperio.ContinuationCodec{ReuseBlockKeys: conf.Whisper.StoreReuseBlockKeys, DirectLateWrites: conf.Whisper.StoreOOODirectWrites, RangeReadsEnabled: func() bool { return app.readPolicyConfig.Load().Whisper.StoreRangeReads }, Reanchor: app.reanchorPacer}
		}
		compactionWarmup := conf.Whisper.StoreCompactionWarmup.Value()
		proofTTL := conf.Whisper.MutationProofScopeTTL.Value()
		app.MetricStore, err = app.openStoreWithHandoff(core, store.Options{
			NativeExportConcurrency:   conf.nativeExportConcurrency(availableMemory),
			NativeImportConcurrency:   conf.Whisper.StoreNativeImportConcurrency,
			NativeCombineWorkers:      conf.Whisper.StoreNativeCombineWorkers,
			NativeCombineMemory:       conf.Whisper.StoreNativeCombineMemory,
			MaintenanceWait:           app.storeMaintenance.wait,
			Continuation:              continuation,
			ColdPack:                  coldPackOptions(conf),
			TimeBuckets:               conf.Whisper.StoreIncrementalMigration && conf.Whisper.StoreTimeBuckets,
			RelayoutRate:              conf.Whisper.StoreTimeBucketsRelayoutRate,
			RelayoutWorkers:           conf.Whisper.StoreTimeBucketsRelayoutWorkers,
			RelayoutReclaimBytes:      uint64(conf.Whisper.StoreTimeBucketsRelayoutReclaimBytes),
			RelayoutMinFreeBytes:      uint64(conf.Whisper.StoreTimeBucketsRelayoutMinFree),
			RelayoutMaxCompactionDebt: uint64(conf.Whisper.StoreTimeBucketsRelayoutMaxDebt),
			ExactBlocks:               conf.Whisper.StoreEncoding == "exact",
			IncrementalSource:         incrementalSource,
			IncrementalSourceComplete: app.legacyWhisperDisabled.Load(),
			IngestFileStages:          conf.Whisper.StoreIncrementalMigration && conf.Whisper.StoreMigrationIngest && !app.legacyWhisperDisabled.Load(),
			IngestLinger:              conf.Whisper.StoreMigrationIngestLinger.Value(),
			IngestGroupBytes:          conf.Whisper.StoreMigrationIngestGroup,
			IngestParallel:            conf.Whisper.StoreMigrationIngestParallel,
			CacheSize:                 conf.Whisper.StoreCacheSize, MemTableSize: conf.Whisper.StoreMemTableSize,

			MutationProofScopeTTL:       &proofTTL,
			SyncInterval:                conf.Whisper.StoreSyncInterval.Value(),
			BlockLoadConcurrency:        conf.Whisper.StoreBlockLoadConcurrency,
			ReadConcurrency:             conf.Whisper.StoreReadConcurrency,
			CompactionWorkers:           storeCompactionWorkers(conf.Whisper.StoreCompactionWorkers, runtime.NumCPU()),
			CompactionRate:              conf.Whisper.StoreCompactionRate,
			CompactionHeadroom:          conf.Whisper.StoreCompactionHeadroom,
			CompactionKeepPacingOnDebt:  !conf.Whisper.StoreCompactionDebtBypass,
			CompactionWarmup:            &compactionWarmup,
			FlushRate:                   conf.Whisper.StoreFlushRate,
			L0CompactionConcurrency:     conf.Whisper.StoreL0CompactionConcurrency,
			L0CompactionThreshold:       conf.Whisper.StoreL0CompactionThreshold,
			L0StopWritesThreshold:       conf.Whisper.StoreL0StopWritesThreshold,
			LBaseMaxBytes:               conf.Whisper.StoreLBaseMaxBytes,
			MaxUnflushedMemTableBytes:   conf.Whisper.StoreMemTableMaxUnflushed,
			MaxOpenFiles:                conf.Whisper.StoreMaxOpenFiles,
			TargetFileSize:              conf.Whisper.StoreTargetFileSize,
			L0TargetFileSize:            conf.Whisper.StoreL0TargetFileSize,
			ParallelTableSyncs:          conf.Whisper.StoreParallelTableSyncs,
			BloomFilterBits:             conf.Whisper.StoreBloomFilterBits,
			WALDir:                      conf.Whisper.StoreWALDir,
			CacheShards:                 conf.Whisper.StoreCacheShards,
			TableCacheShards:            conf.Whisper.StoreTableCacheShards,
			CompactOnce:                 conf.Whisper.StoreCompactOnce,
			FetchSharedIterator:         conf.Whisper.StoreFetchSharedIterator,
			MetadataCacheSize:           conf.Whisper.StoreMetadataCacheSize,
			MetadataCacheCheckpoint:     metadataCheckpointEnabled(conf.Whisper),
			MetadataCacheCheckpointLazy: conf.Whisper.StoreMetadataCacheCheckpointLazy != nil && *conf.Whisper.StoreMetadataCacheCheckpointLazy,
			UpdatePointLookups:          conf.Whisper.StoreUpdatePointLookups,
			BytesPerSync:                conf.Whisper.StoreBytesPerSync,
		})
		if err != nil {
			return nil, fmt.Errorf("open shared storage: %w", err)
		}
		ot := app.MetricStore.OpenTimings()
		zapwriter.Logger("storage").Info("shared store opened", zap.Duration("wal_move", ot.MoveWAL), zap.Duration("pebble", ot.Pebble),
			zap.Duration("configure", ot.Configure),
			zap.Int("block_load_concurrency_configured", conf.Whisper.StoreBlockLoadConcurrency),
			zap.Int64("block_load_concurrency_effective", app.MetricStore.BlockLoadConcurrency()))
		if app.storeHandoffReady {
			// The handoff attached the pending checkpoint before the store
			// opened, too early for restoreWithPendingReads to prewarm it.
			app.startMetadataPrewarm("pending checkpoint", core.PendingNames())
		}
		if conf.Whisper.StorePurgeInvalidNames {
			db := app.MetricStore
			go func() {
				logger := zapwriter.Logger("storage")
				logger.Info("purging metrics with names too long for the store")
				n, err := db.PurgeInvalidNames(context.Background())
				logger.Info("purged metrics with names too long for the store", zap.Int("deleted", n), zap.Error(err))
			}()
		}
		if conf.Whisper.StoreMigrationBaselineCopy != "" {
			receipt, err := validatedLiveBaseline(conf)
			if err != nil {
				return nil, err
			}
			limit, err := app.MetricStore.CatalogHighWatermark(context.Background())
			if err != nil {
				return nil, err
			}
			if receipt.BaselineMaxMetricID != 0 {
				if receipt.BaselineMaxMetricID > limit {
					return nil, errors.New("verified baseline catalog ID ceiling exceeds destination catalog")
				}
				limit = receipt.BaselineMaxMetricID
			}
			app.mirrorState = &persister.MirrorState{ScratchDir: sharedStorePath(conf), BaselineCopy: conf.Whisper.StoreMigrationBaselineCopy, BaselineIDLimit: limit}
		}
		if conf.Whisper.StoreMirrorFiles {
			if err := armStoreSession(conf); err != nil {
				return nil, err
			}
		}
		app.storeInfoMu.Lock()
		app.expirationStats = &expirationStats{}
		app.storeInfoMu.Unlock()
	}

	app.storeInfoMu.Lock()
	app.storeInfoDB = app.MetricStore
	app.storeInfoMu.Unlock()
	return core, nil
}

func (app *App) startAPI(core *cache.Cache) (err error) {
	conf := app.Config
	/* API start */
	if conf.Grpc.Enabled {
		var grpcAddr *net.TCPAddr
		grpcAddr, err = net.ResolveTCPAddr("tcp", conf.Grpc.Listen)
		if err != nil {
			return
		}

		grpcApi := api.New(core)

		if err = grpcApi.Listen(grpcAddr); err != nil {
			return
		}

		app.Api = grpcApi
	}
	/* API end */

	return nil
}

func (app *App) configureCarbonserver(core *cache.Cache) (newMetricsQueue *helper.MetricQueue, err error) {
	conf := app.Config
	if !conf.Carbonserver.Enabled {
		return nil, nil
	}

	if app.v2 == nil && app.MetricStore == nil && (conf.Carbonserver.TrigramIndex || conf.Carbonserver.TrieIndex) {
		if fi, err := os.Lstat(conf.Whisper.DataDir); err != nil {
			return nil, fmt.Errorf("failed to stat whisper data directory: %w", err)
		} else if fi.Mode()&os.ModeSymlink == 1 {
			return nil, fmt.Errorf("whisper data directory is a symlink")
		}
	}

	apiPerPathRateLimiters, globQueryRateLimiters, err := app.carbonserverRateLimiters()
	if err != nil {
		return nil, err
	}

	// TODO: refactor: do not use var name the same as pkg name
	carbonserver := carbonserver.NewCarbonserverListener(core.Get)
	carbonserver.SetCapacityReadLatency(&app.capacityReadLatency)
	carbonserver.SetWhisperData(conf.Whisper.DataDir)
	if app.MetricStore != nil && !conf.Whisper.StoreMirrorFiles && !conf.Whisper.StoreIncrementalMigration {
		carbonserver.SetWhisperData(sharedStorePath(conf))
	}
	if !conf.Whisper.StoreLiveMigration || app.sharedStoreReads.Load() {
		carbonserver.SetMetricStore(app.MetricStore)
	}
	carbonserver.SetMetricStoreFileIndex(conf.Whisper.StoreMirrorFiles || conf.Whisper.StoreIncrementalMigration && !app.legacyWhisperDisabled.Load())
	carbonserver.SetLegacyWhisperDisabled(app.legacyWhisperDisabled.Load())
	if conf.Whisper.StoreIncrementalMigration {
		scratchRoot := sharedStorePath(conf)
		if app.v2 != nil && app.MetricStore != nil && app.MetricStore.ReadOnly() {
			scratchRoot = conf.V2.Path
		}
		carbonserver.SetIncrementalIndexScratch(filepath.Join(scratchRoot, ".incremental-index"))
	}
	carbonserver.SetMaxGlobs(conf.Carbonserver.MaxGlobs)
	carbonserver.SetEmptyResultOk(conf.Carbonserver.EmptyResultOk)
	carbonserver.SetDoNotLog404s(conf.Carbonserver.DoNotLog404s)
	carbonserver.SetFLock(app.Config.Whisper.FLock)
	if claim := app.handoffClaim; claim != nil {
		// A stopping instance offered its listener: take it, or, if that
		// fails, wait while it closes its copy instead of failing to bind.
		app.handoffClaim = nil
		app.inputClaim = claim
		carbonserver.SetListenerInheritor(func(addr *net.TCPAddr) (net.Listener, func() error, error) {
			return claim.Take(addr)
		})
	}
	carbonserver.SetCompressed(app.Config.Whisper.Compressed)
	carbonserver.SetRemoveEmptyFile(app.Config.Whisper.RemoveEmptyFile)
	carbonserver.SetFailOnMaxGlobs(conf.Carbonserver.FailOnMaxGlobs)
	carbonserver.SetMaxMetricsGlobbed(conf.Carbonserver.MaxMetricsGlobbed)
	carbonserver.SetMaxMetricsRendered(conf.Carbonserver.MaxMetricsRendered)
	carbonserver.SetMaxFetchDataGoroutines(conf.Carbonserver.MaxFetchDataGoroutines)
	carbonserver.SetBuckets(conf.Carbonserver.Buckets)
	carbonserver.SetMetricsAsCounters(conf.Carbonserver.MetricsAsCounters)
	carbonserver.SetScanFrequency(conf.Carbonserver.ScanFrequency.Value())
	carbonserver.SetQuotaUsageReportFrequency(conf.Carbonserver.QuotaUsageReportFrequency.Value())
	carbonserver.SetMaxCreatesPerSecond(conf.Carbonserver.MaxCreatesPerSecond)
	carbonserver.SetReadTimeout(conf.Carbonserver.ReadTimeout.Value())
	carbonserver.SetIdleTimeout(conf.Carbonserver.IdleTimeout.Value())
	carbonserver.SetWriteTimeout(conf.Carbonserver.WriteTimeout.Value())
	carbonserver.SetQueryCacheEnabled(conf.Carbonserver.QueryCacheEnabled)
	carbonserver.SetQueryCacheCanonicalKeys(conf.Carbonserver.QueryCacheCanonicalKeys)
	if err := carbonserver.SetQueryRangeCache(conf.Carbonserver.QueryRangeCacheEnabled, conf.Carbonserver.QueryRangeCacheSizeMB, conf.Carbonserver.QueryRangeCacheMutable.Value()); err != nil {
		return nil, err
	}
	carbonserver.SetQueryCacheSizeMB(conf.Carbonserver.QueryCacheSizeMB)
	if err := carbonserver.SetQueryCacheCompression(conf.Carbonserver.QueryCacheCompression); err != nil {
		return nil, err
	}
	carbonserver.SetStreamingQueryCacheEnabled(conf.Carbonserver.StreamingQueryCacheEnabled)
	carbonserver.SetFindCacheEnabled(conf.Carbonserver.FindCacheEnabled)
	carbonserver.SetFindCacheSizeMB(conf.Carbonserver.FindCacheSizeMB)
	carbonserver.SetGlobCacheEnabled(conf.Carbonserver.GlobCacheEnabled)
	carbonserver.SetGlobCacheSizeMB(conf.Carbonserver.GlobCacheSizeMB)
	discoveryCacheTTLs := make(map[string]time.Duration, len(conf.Carbonserver.DiscoveryCacheTTL))
	for prefix, ttl := range conf.Carbonserver.DiscoveryCacheTTL {
		if ttl == nil {
			return nil, fmt.Errorf("discovery-cache-ttl for %q is missing", prefix)
		}
		discoveryCacheTTLs[prefix] = ttl.Value()
	}
	if err := carbonserver.SetDiscoveryCacheTTLs(discoveryCacheTTLs); err != nil {
		return nil, err
	}
	carbonserver.SetTrigramIndex(conf.Carbonserver.TrigramIndex)
	carbonserver.SetTrieIndex(conf.Carbonserver.TrieIndex)
	carbonserver.SetConcurrentIndex(conf.Carbonserver.ConcurrentIndex)
	carbonserver.SetFileListCache(conf.Carbonserver.FileListCache)
	carbonserver.SetFileListCacheVersion(conf.Carbonserver.FileListCacheVersion)
	carbonserver.SetScanWorkers(conf.Carbonserver.ScanWorkers)
	carbonserver.SetInternalStatsDir(conf.Carbonserver.InternalStatsDir)
	carbonserver.SetPercentiles(conf.Carbonserver.Percentiles)
	// carbonserver.SetQueryTimeout(conf.Carbonserver.QueryTimeout.Value())

	carbonserver.SetMaxInflightRequests(conf.Carbonserver.MaxInflightRequests)
	carbonserver.SetNoServiceWhenIndexIsNotReady(conf.Carbonserver.NoServiceWhenIndexIsNotReady)
	carbonserver.SetRenderTraceLoggingEnabled(conf.Carbonserver.RenderTraceLoggingEnabled)

	if conf.Carbonserver.RequestTimeout != nil {
		carbonserver.SetRequestTimeout(conf.Carbonserver.RequestTimeout.Value())
	}
	if len(apiPerPathRateLimiters) > 0 {
		carbonserver.SetAPIPerPathRateLimiter(apiPerPathRateLimiters)
	}
	if len(globQueryRateLimiters) > 0 {
		carbonserver.SetHeavyGlobQueryRateLimiters(globQueryRateLimiters)
	}

	if err := app.configureCarbonserverQuotas(carbonserver); err != nil {
		return nil, err
	}

	newMetricsQueue = app.configureCarbonserverCache(core, carbonserver)

	if conf.Prometheus.Enabled {
		carbonserver.InitPrometheus(app.PromRegisterer)
		app.migrationCollectorOnce.Do(func() { app.PromRegisterer.MustRegister(&migrationCollector{app: app}) })
	}
	if conf.Tracing.Enabled {
		log.Printf("Otel tracing is removed in current verion, ignoring tracing.enabled=true")
	}

	carbonserver.RegisterInternalInfoHandler("cache", core.GetInfo)
	carbonserver.RegisterInternalInfoHandler("config", app.configInfo)
	carbonserver.RegisterInternalInfoHandler("quotaTrim", func() map[string]interface{} {
		app.storeInfoMu.RLock()
		defer app.storeInfoMu.RUnlock()
		if app.expirationStats == nil {
			return nil
		}
		return app.expirationStats.trim.Info()
	})
	if conf.Whisper.StorageBackend == "pebble-chunk" {
		// Configure this callback before early handoff reads start. Its storage
		// lease is installed only after Open validates the destination, and is
		// cleared before Close waits for existing users of that lease.
		carbonserver.RegisterInternalInfoHandler("storage", func() map[string]interface{} {
			app.storeInfoMu.RLock()
			defer app.storeInfoMu.RUnlock()
			if db := app.storeInfoDB; db != nil {
				result := map[string]interface{}{"engine": db.Stats()}
				if migration := app.incrementalMigration.Load(); migration != nil {
					result["migration"] = migration.receipt()
				}
				if migration := app.liveStoreMigration.Load(); migration != nil {
					phase := "files"
					if app.sharedStoreReads.Load() {
						phase = "shared"
					}
					result["migration"] = migration.receipt(phase, nil)
				}
				return result
			}
			return nil
		})
	}

	if app.v2Graphite != nil {
		carbonserver.SetNativeGraphiteReader(app.v2Graphite.reader)
	}
	app.Carbonserver = carbonserver
	return newMetricsQueue, nil
}

func (app *App) carbonserverRateLimiters() (map[string]*carbonserver.ApiPerPathRatelimiter, []*carbonserver.GlobQueryRateLimiter, error) {
	conf := app.Config
	apiPerPathRateLimiters := map[string]*carbonserver.ApiPerPathRatelimiter{}
	for _, rl := range conf.Carbonserver.APIPerPathRateLimiters {
		var timeout time.Duration
		if rl.RequestTimeout != nil {
			timeout = rl.RequestTimeout.Value()
		}
		apiPerPathRateLimiters[rl.Path] = carbonserver.NewApiPerPathRatelimiter(rl.MaxInflightRequests, timeout)
	}
	var globQueryRateLimiters []*carbonserver.GlobQueryRateLimiter
	for _, rl := range conf.Carbonserver.HeavyGlobQueryRateLimiters {
		gqrl, err := carbonserver.NewGlobQueryRateLimiter(rl.Pattern, rl.MaxInflightRequests)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to init Carbonserver.HeavyGlobQueryRateLimiters %s: %w", rl.Pattern, err)
		}
		globQueryRateLimiters = append(globQueryRateLimiters, gqrl)
	}

	return apiPerPathRateLimiters, globQueryRateLimiters, nil
}

func (app *App) configureCarbonserverQuotas(listener *carbonserver.CarbonserverListener) error {
	// v2 owns one catalog + pending admission authority.
	if app.Config.GraphiteV2Enabled() {
		return nil
	}
	conf := app.Config
	if app.Config.Whisper.Quotas != nil {
		if !conf.Carbonserver.ConcurrentIndex || conf.Carbonserver.RealtimeIndex <= 0 {
			return errors.New("concurrent-index and realtime-index needs to be enabled for quota control.")
		}

		app.quotaEstimateConfig.Store(conf)
		sharedStore := app.MetricStore != nil && !conf.Whisper.StoreMirrorFiles
		listener.SetEstimateSize(func(metric string) (logicalSize, physicalSize, dataPoints int64) {
			cfg := app.quotaEstimateConfig.Load().(*Config)
			schema, ok := cfg.Whisper.Schemas.Match(metric)

			if !ok {
				// Why not configurable: go-carbon users
				// should always make sure that there is a default retention policy.
				return 4096 + 172800*12, 4096 + 172800*12, 172800 // 2 days of secondly data
			}

			for _, r := range schema.Retentions {
				dataPoints += int64(r.NumberOfPoints())
			}
			if sharedStore {
				return int64(16+12*len(schema.Retentions)) + dataPoints*12, 0, dataPoints
			}
			logicalSize = 4096 + dataPoints*12
			if cfg.Whisper.Sparse { // we assume that physical size for sparse metrics takes only a part of the logical size
				physicalSize = int64(cfg.Whisper.PhysicalSizeFactor * float32(logicalSize))
			} else {
				physicalSize = logicalSize
			}

			return logicalSize, physicalSize, dataPoints
		})

		listener.SetQuotas(app.Config.getCarbonserverQuotas(conf.Carbonserver.QuotaUsageReportFrequency.Value()))
	}

	return nil
}

func (app *App) configureCarbonserverCache(core *cache.Cache, listener *carbonserver.CarbonserverListener) (newMetricsQueue *helper.MetricQueue) {
	conf := app.Config
	var setConfigRetriever bool
	if conf.Carbonserver.CacheScan {
		listener.SetCacheGetMetricsFunc(core.GetRecentNewMetrics)

		setConfigRetriever = true
	}

	if conf.Carbonserver.RealtimeIndex > 0 {
		newMetricsQueue = listener.SetRealtimeIndex(conf.Carbonserver.RealtimeIndex)

		setConfigRetriever = true
	}
	if setConfigRetriever {
		// Pending reads may start before the persister exists. The parsed
		// policy remains valid throughout startup and persister replacement.
		app.readPolicyConfig.Store(conf)
		retriever := &wspConfigRetriever{config: &app.readPolicyConfig}
		listener.SetConfigRetriever(retriever)
	}

	return newMetricsQueue
}

func (app *App) restoreBeforeReceivers(core *cache.Cache) {
	conf := app.Config
	core.SetRecoveryDrain(true)
	defer core.SetRecoveryDrain(false)

	logger := zapwriter.Logger("app")
	logger.Info("restoring dump before starting receivers",
		zap.String("path", conf.Dump.Path),
		zap.Int("restorePerSecond", conf.Dump.RestorePerSecond),
	)
	restoreStart := time.Now()
	// Build the saved index alongside both dump loading and disk drain. Neither
	// read nor input listeners open until restored history has been persisted.
	if app.Carbonserver != nil {
		app.Carbonserver.WarmupIndex()
	}
	app.Restore(core.AddRestoredBeforeInput, conf.Dump.Path, conf.Dump.RestorePerSecond)
	restoreLoaded := time.Now()
	// The persister already writes what is loaded; prewarm the rest.
	app.startMetadataPrewarmWithCheckpointGate("restored dump", core.MetricNames(), nil)
	// Journal-only capture keeps newer input in a separate durable spool.
	// Its per-metric recovery sources retain journal-before-capture order;
	// persistence need not close the read/copy listeners for hours.
	if app.startupInput == nil || !app.startupInput.journalOnly {
		diagnosticAt := time.Now().Add(5 * time.Second)
		for !core.IsEmpty() {
			if !diagnosticAt.IsZero() && time.Now().After(diagnosticAt) {
				// An empty queue can still have unconfirmed writes holding the drain.
				pebbleWrites, whisperWrites := app.Persister.WriteStats()
				logger.Warn("waiting for dump replay drain",
					zap.Int64("cache-points", core.Size()), zap.Int32("unconfirmed", core.NotConfirmedLength()),
					zap.Any("writeout", core.WriteoutState()), zap.String("queue", core.WriteoutQueue().DebugState()),
					zap.Any("pebble-writes", pebbleWrites), zap.Any("whisper-writes", whisperWrites),
					zap.Uint64("committed-points", app.Persister.CommittedPoints()))
				diagnosticAt = time.Time{}
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	// The collector has not started yet. Separate the accumulated restore
	// counters from live interval statistics instead of reporting minutes of
	// creates/updates as the first single collection interval.
	restoreStats := make(map[string]float64)
	app.Persister.Stat(func(name string, value float64) { restoreStats[name] = value })
	logger.Info("dump restored, starting receivers",
		zap.Duration("load_seconds", restoreLoaded.Sub(restoreStart)),
		zap.Duration("drain_seconds", time.Since(restoreLoaded)),
		zap.Any("persister_stats", restoreStats),
	)
}

func (app *App) listenCarbonserver(core *cache.Cache, newMetricsQueue *helper.MetricQueue) (err error) {
	conf := app.Config
	if cs := app.Carbonserver; cs != nil {
		// Restore bypasses live quotas and notifications, just as before warmup.
		// Start the filesystem scan only after restored files have been written.
		if app.Config.Whisper.Quotas != nil {
			core.SetThrottleWithHash(cs.ShouldThrottleMetricWithHash)
			core.SetCreationThrottle(cs.ShouldThrottleCreation)
		}
		if conf.Carbonserver.CacheScan {
			core.InitCacheScanAdds()
		}
		core.SetNewMetricsQueue(newMetricsQueue)
		core.SetMetricExists(cs.MetricExists)
		if err = cs.Listen(conf.Carbonserver.Listen); err != nil {
			return
		}
		if err = cs.WaitForQuotaIndex(); err != nil {
			return
		}
		if conf.Carbonserver.Grpc.Enabled {
			if err = cs.ListenGRPC(conf.Carbonserver.Grpc.Listen); err != nil {
				return
			}
		}
		app.restart.noteReadsServing()
	}

	return nil
}

// tailGate holds live input on inherited connections until the inherited tail
// has been replayed. After a successful replay every point takes the atomic
// fast path: a blocking receive on the closed channel still takes the channel
// lock, and with every receiver goroutine contending on it that cost 13-15% of
// process CPU on busy stores for the whole life of the process.
type tailGate struct {
	ready chan struct{}
	ok    atomic.Bool
}

// pass waits for the tail replay and reports whether live points may be added.
func (g *tailGate) pass() bool {
	if g.ok.Load() {
		return true
	}
	<-g.ready
	return g.ok.Load()
}

func (app *App) startReceivers(core *cache.Cache) (err error) {
	conf := app.Config
	if app.startupInput != nil {
		app.finishStartupInput(core)
		if conf.Prometheus.Enabled {
			app.startupInput.receiver.InitPrometheus(app.PromRegisterer)
		}
		return nil
	}
	app.Receivers = make([]*NamedReceiver, 0)
	var rcv receiver.Receiver
	var rcvOptions map[string]interface{}

	// A stopping instance that handed reads over may also hand over its input
	// sockets. It completes the tail of input it took meanwhile first, and
	// that tail is replayed before newer socket points reach the cache.
	inherited := app.inheritedInput
	app.inheritedInput = nil
	if claim := app.inputClaim; claim != nil {
		app.inputClaim = nil
		if inherited, err = claim.TakeInput(); err != nil {
			zapwriter.Logger("app").Warn("input handoff failed", zap.Error(err))
			inherited, err = nil, nil
		}
	}
	defer func() {
		if inherited != nil {
			inherited.Close()
		}
	}()
	if inherited == nil {
		if err = app.loadInputTails(core); err != nil {
			return err
		}
		if app.pendingDone != nil {
			if err = app.replayInputLog(core); err != nil {
				return err
			}
		}
	}
	add, addPoint, addPoints := core.Add, core.AddPoint, core.AddPoints
	addPointBatch := core.AddPointBatch
	if receiverStoreHook != nil {
		add, addPoint = receiverStoreHook(add, addPoint)
		addPointBatch = func(names [][]byte, data []points.Point) {
			for i, p := range data {
				addPoint(names[i], p.Value, p.Timestamp)
			}
		}
		addPoints = func(name []byte, data []points.Point) {
			for _, p := range data {
				addPoint(name, p.Value, p.Timestamp)
			}
		}
	}
	addStreamPoint := core.AddStreamPoint
	addStreamPoints := core.AddStreamPoints
	// Start inherited handlers (including dictionary replay and bounded raw
	// socket read-ahead) before replaying the tail. Gate every live sink, on
	// every connection, so corrections in the tail always precede live rows.
	var tail *tailGate
	if inherited != nil {
		tail = &tailGate{ready: make(chan struct{})}
		gate := tail
		defer func() {
			if tail != nil {
				close(tail.ready) // failed startup must not deadlock Stop
			}
		}()
		oldAdd, oldPoint, oldPoints, oldStream := add, addPoint, addPoints, addStreamPoint
		oldBatch := addPointBatch
		oldStreamPoints := addStreamPoints
		addStreamPoints = func(name []byte, data []points.Point, slot *any) {
			if gate.pass() {
				oldStreamPoints(name, data, slot)
			}
		}
		addPointBatch = func(names [][]byte, data []points.Point) {
			if gate.pass() {
				oldBatch(names, data)
			}
		}
		add = func(p *points.Points) {
			if gate.pass() {
				oldAdd(p)
			}
		}
		addPoint = func(name []byte, value float64, ts int64) {
			if gate.pass() {
				oldPoint(name, value, ts)
			}
		}
		addPoints = func(name []byte, data []points.Point) {
			if gate.pass() {
				oldPoints(name, data)
			}
		}
		addStreamPoint = func(name []byte, value float64, ts int64, slot *any) {
			if gate.pass() {
				oldStream(name, value, ts, slot)
			}
		}
	}
	/* UDP start */
	if conf.Udp.Enabled {
		if rcvOptions, err = receiver.WithProtocol(conf.Udp, "udp"); err != nil {
			return
		}

		if rcv, err = receiver.New("udp", rcvOptions, core.Add); err != nil {
			return
		}

		app.Receivers = append(app.Receivers, &NamedReceiver{
			Receiver: rcv,
			Name:     "udp",
		})
	}
	/* UDP end */

	/* TCP start */
	if conf.Tcp.Enabled {
		if rcvOptions, err = receiver.WithProtocol(conf.Tcp, "tcp"); err != nil {
			return
		}

		if h := takeInputReceiver(inherited, "tcp"); h != nil {
			var inheritedTCP *tcp_receiver.TCP
			if inheritedTCP, err = tcp_receiver.NewInherited("tcp", conf.Tcp, add, h); err != nil {
				return
			}
			rcv = inheritedTCP
			if !app.startupInputPauseAt.IsZero() {
				pause := time.Since(app.startupInputPauseAt)
				app.restart.noteInputPause(pause)
				app.startupInputPauseAt = time.Time{}
				zapwriter.Logger("app").Info("startup input capture switched to live input", zap.Duration("input_pause", pause))
			}
			zapwriter.Logger("app").Info("took over input from stopping instance", zap.String("receiver", "tcp"), zap.Int("connections", len(h.Conns)))
		} else if rcv, err = receiver.New("tcp", rcvOptions, add); err != nil {
			return
		}
		if r, ok := rcv.(interface {
			SetPointOut(func(name []byte, value float64, timestamp int64))
		}); ok {
			r.SetPointOut(addPoint)
		}

		if r, ok := rcv.(interface {
			SetPointsOut(func([]byte, []points.Point))
		}); ok {
			r.SetPointsOut(addPoints)
		}

		if r, ok := rcv.(interface {
			SetPointBatchOut(func([][]byte, []points.Point))
		}); ok {
			r.SetPointBatchOut(addPointBatch)
		}

		if r, ok := rcv.(interface {
			SetStreamPointOut(func([]byte, float64, int64, *any))
		}); ok && receiverStoreHook == nil {
			r.SetStreamPointOut(addStreamPoint)
			if batches, ok := rcv.(interface {
				SetStreamPointsOut(func([]byte, []points.Point, *any))
			}); ok {
				batches.SetStreamPointsOut(addStreamPoints)
			}
			if names, ok := rcv.(interface{ SetStreamNameResolver(func([]byte) any) }); ok {
				names.SetStreamNameResolver(core.ResolveStreamName)
			}
		}

		if conf.Prometheus.Enabled {
			rcv.InitPrometheus(app.PromRegisterer)
		}
		if tcp, ok := rcv.(*tcp_receiver.TCP); ok && app.startupCapturedPoints > 0 {
			tcp.SeedCapturedPoints(app.startupCapturedPoints)
			app.startupCapturedPoints = 0
		}

		app.Receivers = append(app.Receivers, &NamedReceiver{
			Receiver: rcv,
			Name:     "tcp",
		})
	}
	/* TCP end */
	if tail != nil {
		if err = app.loadInputTails(core); err != nil {
			return err
		}
		if app.pendingDone != nil {
			if err = app.replayInputLog(core); err != nil {
				return err
			}
		}
		tail.ok.Store(true)
		close(tail.ready)
		tail = nil
		for _, r := range app.Receivers {
			if tcp, ok := r.Receiver.(*tcp_receiver.TCP); ok {
				tcp.FinishInputReplay()
			}
		}
	}

	/* PICKLE start */
	if conf.Pickle.Enabled {
		if rcvOptions, err = receiver.WithProtocol(conf.Pickle, "pickle"); err != nil {
			return
		}

		if rcv, err = receiver.New("pickle", rcvOptions, core.Add); err != nil {
			return
		}

		app.Receivers = append(app.Receivers, &NamedReceiver{
			Receiver: rcv,
			Name:     "pickle",
		})
	}
	/* PICKLE end */

	/* CUSTOM RECEIVERS start */
	for receiverName, receiverOptions := range conf.Receiver {
		if rcv, err = receiver.New(receiverName, receiverOptions, core.Add); err != nil {
			return
		}

		app.Receivers = append(app.Receivers, &NamedReceiver{
			Receiver: rcv,
			Name:     receiverName,
		})
	}
	/* CUSTOM RECEIVERS end */

	app.restart.noteInputOpened()
	return nil
}

func (app *App) startCarbonlink(core *cache.Cache) (err error) {
	conf := app.Config
	/* CARBONLINK start */
	if conf.Carbonlink.Enabled {
		var linkAddr *net.TCPAddr
		linkAddr, err = net.ResolveTCPAddr("tcp", conf.Carbonlink.Listen)
		if err != nil {
			return
		}

		carbonlink := cache.NewCarbonlinkListener(core)
		carbonlink.SetReadTimeout(conf.Carbonlink.ReadTimeout.Value())
		// carbonlink.SetQueryTimeout(conf.Carbonlink.QueryTimeout.Value())

		if err = carbonlink.Listen(linkAddr); err != nil {
			return
		}

		app.CarbonLink = carbonlink
	}
	/* CARBONLINK end */

	return nil
}

func (app *App) startBuckyd() (err error) {
	conf := app.Config
	if conf.Buckyd.Enabled {
		app.Buckyd, err = buckyd.New(conf.Buckyd, app.MetricStore)
		if err != nil {
			return fmt.Errorf("configure buckyd: %w", err)
		}
		if !app.Buckyd.AuthSecretReady() {
			zapwriter.Logger("app").Warn("buckyd authentication secret unavailable; management returns 503 while input continues",
				zap.String("setting", "buckyd.wait-for-auth-secret"))
		}
		if conf.Prometheus.Enabled {
			service := app.Buckyd
			app.PromRegisterer.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
				Name: "buckyd_transfer_max_compaction_debt_bytes",
				Help: "Effective live transfer compaction debt cap in bytes; zero or negative means no debt check.",
			}, func() float64 { return float64(service.TransferMaxCompactionDebt()) }))
			app.PromRegisterer.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
				Name: "buckyd_auth_secret_ready",
				Help: "One when Buckyd has loaded its authentication secret; zero while management requests return 503 and retry delivery.",
			}, func() float64 {
				if service.AuthSecretReady() {
					return 1
				}
				return 0
			}))
		}
		if app.metricStoreIndex != nil {
			app.Buckyd.SetOnChange(app.metricStoreIndex.notify)
		}
		if app.Carbonserver != nil {
			app.Buckyd.SetOnNativeImport(app.Carbonserver.QueueNewMetric)
		}
		app.configureExpirationEvidence()
		app.configureTransferCache()
		if err := app.configureStoreCopy(); err != nil {
			return fmt.Errorf("configure store copy: %w", err)
		}
		if err = app.Buckyd.Start(); err != nil {
			return fmt.Errorf("start buckyd: %w", err)
		}
	}

	return nil
}

// Loop ...
func (app *App) Loop() {
	app.RLock()
	exitChan := app.exit
	app.RUnlock()

	if exitChan != nil {
		<-app.exit
	}
}

func (app *App) CheckPersisterPolicyConsistencies(rate int, printInconsistentMetrics bool) {
	if app.Config.Whisper.StorageBackend == "pebble-chunk" {
		log.Print("the file policy consistency checker is unavailable for shared storage; inspect metric policies through carbonserver info")
		return
	}
	p := persister.NewWhisper(
		app.Config.Whisper.DataDir,
		app.Config.Whisper.Schemas,
		app.Config.Whisper.Aggregation,
		nil, nil, nil, nil,
	)
	err := p.CheckPolicyConsistencies(rate, printInconsistentMetrics)
	if err != nil {
		log.Printf("failed to check policy consistencies: %s\n", err)
		return
	}
}

func (app *App) configInfo() map[string]interface{} {
	infos := map[string]interface{}{}
	for name, file := range map[string]string{
		"app":         app.ConfigFilename,
		"schema":      app.Config.Whisper.SchemasFilename,
		"aggregation": app.Config.Whisper.AggregationFilename,
		"quota":       app.Config.Whisper.QuotasFilename,
	} {
		if data, err := os.ReadFile(file); err != nil {
			infos[name] = err.Error()
		} else {
			infos[name] = string(data)
		}
	}
	return infos
}
