package carbon

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-graphite/go-carbon/carbonserver"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

type v2Config struct {
	BaselinePath   string `toml:"baseline-path"`
	YoungPartBytes uint64 `toml:"young-part-bytes"`
	// FutureLimit refuses points stamped further ahead than this; 0 keeps all.
	FutureLimit Duration `toml:"future-limit"`

	// L0Dir holds the L0 run files (v2L0Dir); empty selects the default.
	L0Dir           string `toml:"l0-dir"`
	Producers       int    `toml:"producers"`
	Shards          int    `toml:"shards"`
	ReadBudgetBytes int64  `toml:"read-budget-bytes"`
	// IDKeys makes seals write ID-keyed parts through the store name
	// dictionary. Vshard moves of ID-keyed parts are not supported yet.
	IDKeys                 bool                 `toml:"id-keys"`
	MirrorWrites           string               `toml:"mirror-writes,omitempty"`
	MirrorPath             string               `toml:"mirror-path,omitempty"`
	GraphiteRead           bool                 `toml:"graphite-read"`
	GraphitePath           string               `toml:"graphite-path"`
	GraphiteListen         string               `toml:"graphite-listen"`
	Enabled                bool                 `toml:"enabled"`
	Mode                   string               `toml:"mode,omitempty"`
	Path                   string               `toml:"path,omitempty"`
	SealInterval           *Duration            `toml:"seal-interval,omitempty"`
	SealMaxRows            int                  `toml:"seal-max-rows,omitempty"`
	Prometheus             *promWriteConfig     `toml:"prometheus,omitempty"`
	PromBlockUpload        bool                 `toml:"prom-block-upload,omitempty"`
	PromReadOnly           bool                 `toml:"prom-read-only"`
	PromPartsPath          string               `toml:"prom-parts-path"`
	PromJournalS3          *promJournalS3Config `toml:"prom-journal-s3"`
	PromPartsS3            *promPartsS3Config   `toml:"prom-parts-s3"`
	PromMmapIndexDir       string               `toml:"prom-mmap-index-dir"`
	PromUseImportedIndexes bool                 `toml:"prom-use-imported-indexes"`
	PromSelectMemoryBytes  int64                `toml:"prom-select-memory-budget-bytes,omitempty"`
	PromSelectWorkers      int                  `toml:"prom-select-workers"`
	PromCacheShards        int                  `toml:"prom-cache-shards"`
	PromRowReadBytes       int                  `toml:"prom-row-read-bytes"`
	PromLabelResidentBytes int64                `toml:"prom-label-resident-bytes"`
	PromSparseIndexMinAge  *Duration            `toml:"prom-sparse-index-min-age"`
	PromIndexReceiptDir    string               `toml:"prom-index-receipt-dir"`
	PromPostingsCacheBytes int64                `toml:"prom-postings-cache-bytes"`
	PromBlocksCacheBytes   int64                `toml:"prom-blocks-cache-bytes"`
	PromHistory            *promHistoryConfig   `toml:"prom-history"`
	PromQuery              *promQueryConfig     `toml:"prom-query"`
}

type promHistoryConfig struct {
	Tenants map[string]promHistoryTenantConfig `toml:"tenants"`
}

type promHistoryTenantConfig struct {
	FileBucket                  string               `toml:"file-bucket"`
	IndexLookupCacheBytes       int64                `toml:"index-lookup-cache-bytes"`
	S3                          *promHistoryS3Config `toml:"s3"`
	CutoverMS                   *int64               `toml:"cutover-ms"`
	StartupHeaderPrepareTimeout *Duration            `toml:"startup-header-prepare-timeout"`
	SyncInterval                *Duration            `toml:"sync-interval,omitempty"`
	DeletionDelay               *Duration            `toml:"deletion-delay,omitempty"`
	MaxIndexAge                 *Duration            `toml:"max-index-age,omitempty"`
	MetaFetchConcurrency        int                  `toml:"meta-fetch-concurrency,omitempty"`
	ScanIfIndexMissing          bool                 `toml:"scan-if-index-missing,omitempty"`
}

type promQueryConfig struct {
	prom.QueryLimits
	OverridesFile    string `toml:"overrides-file"`
	AuxiliaryEnabled bool   `toml:"auxiliary-enabled"`
}

func defaultGraphiteV2Config() *v2Config {
	return &v2Config{IDKeys: true, FutureLimit: Duration{48 * time.Hour}}
}

// GraphiteV2Enabled reports whether the canonical Graphite owner is selected.
func (cfg *Config) GraphiteV2Enabled() bool {
	return cfg.V2 != nil && cfg.V2.Enabled && !cfg.PrometheusWritable() && !cfg.PrometheusReadOnly()
}

// PrometheusReadOnly reports whether this daemon runs the dedicated Prometheus reader.
func (cfg *Config) PrometheusReadOnly() bool {
	return cfg.V2 != nil && cfg.V2.Enabled && cfg.V2.PromReadOnly
}

func (v *v2Config) promReaderOptions() prompart.ReaderOptions {
	options := prompart.ReaderOptions{
		PostingsCacheBytes: v.PromPostingsCacheBytes,
		BlocksCacheBytes:   v.PromBlocksCacheBytes,
		CacheShards:        v.PromCacheShards,
		MmapIndexDir:       v.PromMmapIndexDir,
		UseImportedIndexes: v.PromUseImportedIndexes,
		IndexReceiptDir:    v.PromIndexReceiptDir,
		SelectWorkers:      v.PromSelectWorkers,
		RowReadBytes:       v.PromRowReadBytes,
		LabelResidentBytes: v.PromLabelResidentBytes,
	}
	if v.PromSparseIndexMinAge != nil {
		options.SparseIndexMinAge = v.PromSparseIndexMinAge.Value()
	}
	return options
}

func validateV2Config(cfg *Config) error {
	if err := validateV2Mirror(cfg); err != nil {
		return err
	}
	if err := validateV2GraphiteRead(cfg); err != nil {
		return err
	}
	v := cfg.V2
	if v == nil {
		return nil
	}
	if v.PromSelectMemoryBytes < 0 {
		return errors.New("v2.prom-select-memory-budget-bytes must be non-negative")
	}
	options := v.promReaderOptions()
	if err := options.Validate(); err != nil {
		return err
	}
	if v.PromBlockUpload || v.PromJournalS3 != nil || v.Prometheus != nil {
		return validateV2PromWritable(cfg)
	}
	if cfg.GraphiteV2Enabled() && (v.GraphiteRead || cfg.mirrorPath() != "") {
		return errors.New("the canonical Graphite owner cannot share a daemon with the native Graphite reader or mirror")
	}
	if !v.PromReadOnly && v.PromPartsPath == "" && v.PromPartsS3 == nil && v.PromQuery == nil && v.PromHistory == nil &&
		v.PromPostingsCacheBytes == 0 && v.PromBlocksCacheBytes == 0 && v.PromMmapIndexDir == "" &&
		!v.PromUseImportedIndexes && v.PromIndexReceiptDir == "" && v.PromSelectMemoryBytes == 0 && options.SparseIndexMinAge == 0 &&
		options.CacheShards <= 1 && options.SelectWorkers == 0 && options.RowReadBytes == 0 && options.LabelResidentBytes == 0 {
		return nil
	}
	if !cfg.PrometheusReadOnly() {
		return errors.New("v2 requires both enabled and prom-read-only")
	}
	hasHistory := v.PromHistory != nil && len(v.PromHistory.Tenants) != 0
	if s3 := v.PromPartsS3; s3 != nil {
		if s3.ConcurrentPuts != 0 {
			return errors.New("v2.prom-parts-s3 concurrent-puts requires v2.prom-block-upload")
		}
		if v.PromPartsPath != "" {
			return errors.New("v2.prom-parts-s3 and v2.prom-parts-path are mutually exclusive")
		}
		if err := s3.readerConfig().Validate(options); err != nil {
			return fmt.Errorf("v2.prom-parts-s3: %w", err)
		}
	} else if (v.PromPartsPath != "" || !hasHistory) && !filepath.IsAbs(v.PromPartsPath) {
		return errors.New("v2.prom-parts-path must be absolute")
	}
	if hasHistory {
		for _, tenant := range slices.Sorted(maps.Keys(v.PromHistory.Tenants)) {
			if strings.TrimSpace(tenant) == "" || !utf8.ValidString(tenant) {
				return errors.New("v2.prom-history tenant must be nonempty UTF-8")
			}
			mount := v.PromHistory.Tenants[tenant]
			if mount.CutoverMS != nil && v.PromPartsPath == "" && v.PromPartsS3 == nil {
				return fmt.Errorf("v2.prom-history tenant %q: cutover-ms requires a native Prometheus inventory", tenant)
			}
			if err := mount.validate(); err != nil {
				return fmt.Errorf("v2.prom-history tenant %q: %w", tenant, err)
			}
		}
	}
	if err := validatePromOnly(cfg, "v2.prom-read-only"); err != nil {
		return err
	}
	if v.PromQuery != nil {
		if err := v.PromQuery.QueryLimits.Validate(); err != nil {
			return fmt.Errorf("v2.prom-query: %w", err)
		}
	}
	for _, key := range cfg.unknownKeys {
		if strings.EqualFold(key[0], "v2") {
			return fmt.Errorf("unsupported v2.prom-read-only setting %q", key.String())
		}
	}
	return nil
}

func validatePromOnly(cfg *Config, mode string) error {
	if !cfg.Carbonserver.Enabled {
		return fmt.Errorf("%s requires carbonserver", mode)
	}
	if cfg.Whisper.Enabled || cfg.Whisper.StorageBackend == "pebble-chunk" ||
		cfg.Tcp != nil && cfg.Tcp.Enabled || cfg.Udp != nil && cfg.Udp.Enabled ||
		cfg.Pickle != nil && cfg.Pickle.Enabled || len(cfg.Receiver) != 0 ||
		cfg.Grpc.Enabled || cfg.Carbonserver.Grpc.Enabled || cfg.Carbonlink.Enabled ||
		cfg.Tags.Enabled || cfg.Buckyd.Enabled || cfg.Dump.Enabled || cfg.Dump.HandoffSupervisor ||
		cfg.Dump.StoreInputHandoff || cfg.InputLog.Enabled {
		return fmt.Errorf("%s requires disabling classic storage, receivers, tags, buckyd, dump, and input-log", mode)
	}
	return nil
}

func (app *App) startV2PromReadOnly() error {
	config := app.Config.V2
	var policy prom.QueryLimitPolicy
	if q := config.PromQuery; q != nil {
		var err error
		policy, err = prom.LoadQueryLimitPolicy(q.QueryLimits, q.OverridesFile)
		if err != nil {
			return fmt.Errorf("v2.prom-query: %w", err)
		}
	}
	ctx := context.Background()
	parts, err := config.openPromParts(ctx)
	if err != nil {
		return fmt.Errorf("open sealed Prometheus inventory: %w", err)
	}
	if config.PromPartsS3 != nil && config.PromPartsS3.CacheBytes > 0 {
		zapwriter.Logger("app").Info("Opened cached Prometheus S3 inventory", zap.Uint64("inventory_bytes_hashed", parts.S3StartupBytesHashed()))
	}
	history, err := config.openPromHistory(ctx, nil)
	if err != nil {
		if parts != nil {
			err = errors.Join(err, parts.Close())
		}
		return err
	}
	return app.startPromCarbonserver(parts, history, policy)
}

func (v *v2Config) openPromHistory(ctx context.Context, metrics *prommetrics.Owner) (*prompart.HistoryReader, error) {
	if v.PromHistory == nil || len(v.PromHistory.Tenants) == 0 {
		return nil, nil
	}
	sources := make(map[string]prompart.HistorySource, len(v.PromHistory.Tenants))
	for tenant, mount := range v.PromHistory.Tenants {
		source := mount.source()
		if metrics != nil && source.S3Bucket != nil {
			client := &source.S3Bucket.Client
			client.APIOptions = append(client.APIOptions, metrics.S3APIOption(prommetrics.Reader), metrics.ObserveRead)
		}
		sources[tenant] = source
	}
	history, err := prompart.OpenHistorySources(ctx, sources)
	if err != nil {
		return nil, fmt.Errorf("open Prometheus history: %w", err)
	}
	return history, nil
}

func (app *App) startPromCarbonserver(parts *prompart.Reader, history *prompart.HistoryReader, policy prom.QueryLimitPolicy) error {
	conf := app.Config.Carbonserver
	listener := carbonserver.NewCarbonserverListener(nil)
	listener.SetPromParts(parts)
	listener.SetPromHistory(history)
	listener.SetPromQueryLimits(policy)
	if budget := selectmem.New(app.Config.V2.PromSelectMemoryBytes); budget != nil {
		listener.SetPromSelectMemoryBudget(budget)
		app.registerPromSelectMemory(budget)
	}
	query := app.Config.V2.PromQuery
	listener.SetPromAuxiliaryEnabled(query != nil && query.AuxiliaryEnabled)
	if app.promWriteOwner != nil {
		listener.SetPromAuxiliaryReader(app.promWriteOwner)
		listener.SetPromOwnerAccounting(app.promWriteOwner)
	}
	listener.SetReadTimeout(conf.ReadTimeout.Value())
	listener.SetIdleTimeout(conf.IdleTimeout.Value())
	listener.SetWriteTimeout(conf.WriteTimeout.Value())
	if conf.RequestTimeout != nil {
		listener.SetRequestTimeout(conf.RequestTimeout.Value())
	}
	app.Carbonserver = listener // Start's failure cleanup owns it from here.
	return listener.Listen(conf.Listen)
}
