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

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/s3store"
	promreceiver "github.com/go-graphite/go-carbon/receiver/prometheus"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

type promWriteConfig struct {
	promreceiver.Options
	RemoteRetention              *promRemoteRetentionConfig `toml:"remote-retention,omitempty"`
	BlockUpload                  *promBlockUploadConfig     `toml:"block-upload,omitempty"`
	Limits                       prom.WriteLimits           `toml:"limits,omitempty"`
	OverridesFile                string                     `toml:"overrides-file,omitempty"`
	ActivityTimeout              *Duration                  `toml:"active-series-idle-timeout,omitempty"`
	OutOfOrderWindow             *Duration                  `toml:"out-of-order-time-window,omitempty"`
	IntakeCheckpointPrefix       string                     `toml:"intake-checkpoint-prefix,omitempty"`
	IntakeCheckpointWriteVersion *int                       `toml:"intake-checkpoint-write-version,omitempty"`
	RetireJournal                bool                       `toml:"checkpoint-retire-journal,omitempty"`
	ArchiveInterval              *Duration                  `toml:"archive-interval,omitempty"`
	WriterSealCacheBytes         int64                      `toml:"writer-seal-cache-bytes,omitempty"`
	ArchiveMinAge                *Duration                  `toml:"archive-min-age,omitempty"`
}

type promRemoteRetentionConfig struct {
	Mode                    prompart.S3RetentionMode    `toml:"mode,omitempty"`
	CatalogPrefix           string                      `toml:"catalog-prefix,omitempty"`
	CompactCatalogPrefix    string                      `toml:"compact-catalog-prefix,omitempty"`
	CompactDataStorageClass types.StorageClass          `toml:"compact-data-storage-class,omitempty"`
	RequireManagedCompact   bool                        `toml:"require-managed-compact,omitempty"`
	CompactCascade          bool                        `toml:"compact-cascade,omitempty"`
	Window                  *Duration                   `toml:"retention-window,omitempty"`
	CompactExpiryWindow     *Duration                   `toml:"compact-expiry-window,omitempty"`
	CompactMirror           *promCompactMirrorConfig    `toml:"compact-mirror,omitempty"`
	CompactStock            *prompart.IntakeStockBudget `toml:"compact-stock,omitempty"`
}

type promCompactMirrorConfig struct {
	Bucket         string    `toml:"bucket"`
	Region         string    `toml:"region"`
	Endpoint       string    `toml:"endpoint,omitempty"`
	PathStyle      bool      `toml:"path-style,omitempty"`
	CatalogPrefix  string    `toml:"catalog-prefix"`
	RequestTimeout *Duration `toml:"request-timeout,omitempty"`
}

func (c *promCompactMirrorConfig) readConfig() *prompart.S3ReadConfig {
	if c == nil {
		return nil
	}
	cfg := &prompart.S3ReadConfig{
		Bucket: c.Bucket, CatalogPrefix: c.CatalogPrefix, RequireManagedCompact: true,
		Client: s3store.Config{Region: c.Region, Endpoint: c.Endpoint, PathStyle: c.PathStyle},
	}
	if c.RequestTimeout != nil {
		cfg.RequestTimeout = c.RequestTimeout.Value()
	}
	return cfg
}

func (c *promRemoteRetentionConfig) mode() prompart.S3RetentionMode {
	if c == nil {
		return prompart.S3RetentionOff
	}
	return c.Mode
}

func (c *promRemoteRetentionConfig) window() time.Duration {
	if c == nil || c.Window == nil {
		return 0
	}
	return c.Window.Value()
}

// PrometheusWritable reports whether this daemon owns the remote-write intake and store.
func (cfg *Config) PrometheusWritable() bool {
	return cfg.V2 != nil && cfg.V2.Prometheus != nil
}

func validateV2PromWritable(cfg *Config) error {
	v := cfg.V2
	p := v.Prometheus
	if p == nil || !v.Enabled || v.Mode != "v2-only" || p.Listen == "" {
		return errors.New("writable Prometheus requires v2.enabled, mode = v2-only and v2.prometheus.listen")
	}
	if journal := v.PromJournalS3.journalConfig(); journal != nil {
		if err := journal.Validate(); err != nil {
			return fmt.Errorf("v2.prom-journal-s3: %w", err)
		}
	}
	if !filepath.IsAbs(v.Path) {
		return errors.New("writable Prometheus v2.path must be absolute")
	}
	if v.SealInterval != nil && v.SealInterval.Value() <= 0 || v.SealMaxRows < 0 ||
		p.OutOfOrderWindow != nil && p.OutOfOrderWindow.Value() < 0 {
		return errors.New("invalid writable Prometheus seal or out-of-order setting")
	}
	if _, err := p.InflightRequestLimit(); err != nil {
		return fmt.Errorf("v2.prometheus: %w", err)
	}
	if _, err := p.InflightRequestBytesLimit(); err != nil {
		return fmt.Errorf("v2.prometheus: %w", err)
	}
	if err := p.BlockUpload.validate(); err != nil {
		return err
	}
	if p.RulerGenerations != nil && len(p.RulerGenerations.TokenFiles) == 0 {
		return errors.New("v2.prometheus.ruler-generations requires dedicated bearer token files")
	}
	if err := p.Limits.Validate(); err != nil {
		return err
	}
	if p.ActivityTimeout != nil && p.ActivityTimeout.Value() <= 0 {
		return errors.New("active-series-idle-timeout must be positive")
	}
	if v.PromReadOnly || v.PromPartsPath != "" ||
		v.GraphiteRead || v.MirrorWrites == "shadow" {
		return errors.New("writable Prometheus requires a dedicated native owner")
	}
	if v.PromBlockUpload {
		if v.PromPartsS3 == nil || v.PromPartsS3.RefreshInterval != nil {
			return errors.New("v2.prom-block-upload requires v2.prom-parts-s3 without a refresh interval")
		}
		if v.PromPartsS3.CatalogPrefix != "" {
			return errors.New("writable Prometheus configures catalog publication under v2.prometheus.remote-retention")
		}
		if err := v.PromPartsS3.uploadConfig().Validate(v.promReaderOptions()); err != nil {
			return fmt.Errorf("v2.prom-parts-s3: %w", err)
		}
	} else if v.PromPartsS3 != nil {
		return errors.New("writable v2.prom-parts-s3 requires v2.prom-block-upload")
	}
	if version := p.IntakeCheckpointWriteVersion; version != nil {
		if *version != 1 && *version != 2 {
			return errors.New("v2.prometheus.intake-checkpoint-write-version must be 1 or 2")
		}
		if *version == 2 && p.IntakeCheckpointPrefix == "" {
			return errors.New("v2.prometheus.intake-checkpoint-write-version = 2 requires intake-checkpoint-prefix")
		}
	}
	if err := p.RemoteRetention.mode().Validate(p.IntakeCheckpointPrefix); err != nil {
		return err
	}
	if p.RemoteRetention != nil {
		if err := prompart.ValidateS3CatalogPublication(p.RemoteRetention.CatalogPrefix, p.RemoteRetention.mode()); err != nil {
			return err
		}
		if p.RemoteRetention.CompactCatalogPrefix == "" || p.RemoteRetention.mode() != prompart.S3RetentionReclaim {
			if err := prompart.ValidateCatalogExpiry(p.RemoteRetention.mode(), p.RemoteRetention.CatalogPrefix, p.RemoteRetention.window()); err != nil {
				return err
			}
		}
		if p.RemoteRetention.CatalogPrefix != "" && !v.PromBlockUpload {
			return errors.New("remote-retention catalog-prefix requires v2.prom-block-upload")
		}
	}
	if p.IntakeCheckpointPrefix != "" {
		var upload *prompart.S3BlockUploadConfig
		if v.PromBlockUpload {
			config := v.PromPartsS3.uploadConfig()
			upload = &config
		}
		if err := prompart.ValidateIntakeCheckpoint(p.IntakeCheckpointPrefix, v.PromJournalS3.journalConfig(), upload); err != nil {
			return err
		}
	}
	publication := v.promPublicationConfig()
	if err := publication.ValidateCompactCatalog(); err != nil {
		return err
	}
	if err := publication.ValidateWriterSealCache(); err != nil {
		return err
	}
	if p.ArchiveInterval != nil && p.ArchiveInterval.Value() <= 0 ||
		p.ArchiveMinAge != nil && (p.ArchiveInterval == nil || p.ArchiveMinAge.Value() < 0) {
		return errors.New("invalid writable Prometheus archive setting")
	}
	if v.PromHistory != nil {
		if p.ArchiveInterval == nil {
			return errors.New("writable Prometheus history requires an archive policy")
		}
		for _, tenant := range slices.Sorted(maps.Keys(v.PromHistory.Tenants)) {
			mount := v.PromHistory.Tenants[tenant]
			if strings.TrimSpace(tenant) == "" || !utf8.ValidString(tenant) || mount.CutoverMS == nil {
				return fmt.Errorf("writable Prometheus history tenant %q requires a valid tenant and cutover-ms", tenant)
			}
			if err := mount.validate(); err != nil {
				return fmt.Errorf("v2.prom-history tenant %q: %w", tenant, err)
			}
		}
	}
	if v.PromMmapIndexDir != "" || v.PromUseImportedIndexes || v.PromIndexReceiptDir != "" || v.PromSparseIndexMinAge != nil {
		return errors.New("imported index settings require a sealed Prometheus inventory")
	}
	if v.PromQuery != nil {
		if err := v.PromQuery.QueryLimits.Validate(); err != nil {
			return fmt.Errorf("v2.prom-query: %w", err)
		}
	}
	for _, key := range cfg.unknownKeys {
		if strings.EqualFold(key[0], "v2") {
			return fmt.Errorf("unsupported writable Prometheus setting %q", key.String())
		}
	}
	return validatePromOnly(cfg, "writable Prometheus")
}

func (v *v2Config) promPublicationConfig() v2daemon.PrometheusConfig {
	options := v.Prometheus
	cfg := v2daemon.PrometheusConfig{
		WriterSealCacheBytes:   options.WriterSealCacheBytes,
		RemoteRetention:        options.RemoteRetention.mode(),
		RemoteRetentionWindow:  options.RemoteRetention.window(),
		IntakeCheckpointPrefix: options.IntakeCheckpointPrefix,
		JournalS3:              v.PromJournalS3.journalConfig(),
	}
	if options.RemoteRetention != nil {
		cfg.CompactCatalogPrefix = options.RemoteRetention.CompactCatalogPrefix
		cfg.CompactDataStorageClass = options.RemoteRetention.CompactDataStorageClass
		cfg.RequireManagedCompact = options.RemoteRetention.RequireManagedCompact
		cfg.CompactCascade = options.RemoteRetention.CompactCascade
		cfg.CompactMirror = options.RemoteRetention.CompactMirror.readConfig()
		cfg.CompactStock = options.RemoteRetention.CompactStock
		if window := options.RemoteRetention.CompactExpiryWindow; window != nil {
			cfg.CompactExpiryWindow = window.Value()
		}
	}
	if v.PromBlockUpload {
		upload := v.PromPartsS3.uploadConfig()
		if options.RemoteRetention != nil {
			upload.CatalogPrefix = options.RemoteRetention.CatalogPrefix
		}
		cfg.BlockS3 = &upload
	}
	if options.ArchiveInterval != nil {
		cfg.Archive = &v2daemon.PrometheusArchivePolicy{Interval: options.ArchiveInterval.Value(), MinAge: 2 * time.Hour}
		if options.ArchiveMinAge != nil {
			cfg.Archive.MinAge = options.ArchiveMinAge.Value()
		}
	}
	return cfg
}

func (app *App) startV2PromWritable(ctx context.Context) error {
	v := app.Config.V2
	options := v.Prometheus
	var policy prom.QueryLimitPolicy
	if q := v.PromQuery; q != nil {
		var err error
		policy, err = prom.LoadQueryLimitPolicy(q.QueryLimits, q.OverridesFile)
		if err != nil {
			return fmt.Errorf("v2.prom-query: %w", err)
		}
	}
	cfg := v.promPublicationConfig()
	cfg.Path, cfg.SealMaxRows, cfg.Reader = v.Path, v.SealMaxRows, v.promReaderOptions()
	if v.SealInterval != nil {
		cfg.SealInterval = v.SealInterval.Value()
	}
	if options.OutOfOrderWindow != nil {
		cfg.OutOfOrderWindow = options.OutOfOrderWindow.Value()
	}
	var err error
	cfg.Limits, err = prom.NewWriteLimitPolicy(options.Limits, options.OverridesFile)
	if err != nil {
		return fmt.Errorf("v2.prometheus write limits: %w", err)
	}
	if options.ActivityTimeout != nil {
		cfg.ActivityTimeout = options.ActivityTimeout.Value()
	}
	cfg.MaxExemplars = options.MaxExemplars
	cfg.RetireJournal = options.RetireJournal
	cfg.RulerGenerations = options.RulerGenerations != nil
	cfg.IntakeCheckpointIncrementalWrites = options.IntakeCheckpointWriteVersion != nil && *options.IntakeCheckpointWriteVersion == 2
	if cfg.BlockS3 != nil {
		if err := setPromPartsS3Credentials(&cfg.BlockS3.Read); err != nil {
			return err
		}
	}
	if cfg.CompactMirror != nil {
		if err := setPromPartsS3Credentials(cfg.CompactMirror); err != nil {
			return fmt.Errorf("Prometheus compact-mirror: %w", err)
		}
	}
	if v.PromHistory != nil {
		cfg.Cutover = make(map[string]int64, len(v.PromHistory.Tenants))
		for tenant, mount := range v.PromHistory.Tenants {
			cfg.Cutover[tenant] = *mount.CutoverMS
		}
	}
	if app.Config.Prometheus.Enabled && app.PromRegisterer != nil {
		app.promWriteMetrics, err = prommetrics.NewOwner(app.PromRegisterer)
		if err != nil {
			return fmt.Errorf("register Prometheus owner metrics: %w", err)
		}
		if cfg.RemoteRetention.Enabled() {
			if err := app.promWriteMetrics.EnableRetention(app.PromRegisterer); err != nil {
				app.promWriteMetrics.Unregister(app.PromRegisterer)
				app.promWriteMetrics = nil
				return fmt.Errorf("register Prometheus remote retention metrics: %w", err)
			}
		}
		if cfg.CompactCatalogPrefix != "" {
			if err := app.promWriteMetrics.EnableCompactCatalog(app.PromRegisterer); err != nil {
				app.promWriteMetrics.Unregister(app.PromRegisterer)
				app.promWriteMetrics = nil
				return fmt.Errorf("register Prometheus compact catalog metrics: %w", err)
			}
		}
		cfg.Metrics = app.promWriteMetrics
	}
	owner, err := v2daemon.OpenPrometheusStore(ctx, cfg)
	if err != nil {
		return err
	}
	app.promWriteOwner = owner
	history, err := v.openPromHistory(ctx, cfg.Metrics)
	if err != nil {
		return err
	}
	if err := app.startPromCarbonserver(owner.Reader(), history, policy); err != nil {
		return err
	}
	receiverOptions := options.Options
	receiverOptions.Limits = cfg.Limits
	receiverOptions.Metrics = cfg.Metrics
	app.promWriteReceiver, err = promreceiver.New(receiverOptions, owner)
	if err != nil {
		return err
	}
	return app.startPromBlockUpload(options.BlockUpload, cfg)
}

// Only tenant write limits are mutable on a running writable owner.
func (app *App) reloadV2PromWriteLimits() error {
	cfg, err := loadConfig(app.ConfigFilename)
	if err != nil {
		return err
	}
	if app.promWriteOwner == nil || !cfg.PrometheusWritable() {
		return errors.New("writable Prometheus configuration requires a restart")
	}
	options := cfg.V2.Prometheus
	return app.promWriteOwner.ConfigureWriteLimits(options.Limits, options.OverridesFile)
}

func (app *App) stopV2PromWritable() {
	app.stopPromBlockUpload()
	if app.promWriteReceiver != nil {
		app.promWriteReceiver.Stop()
		app.promWriteReceiver = nil
	}
	if app.promWriteOwner != nil {
		if err := app.promWriteOwner.Close(); err != nil {
			zapwriter.Logger("app").Error("close writable Prometheus owner", zap.Error(err))
		}
		app.promWriteOwner = nil
	}
	if app.promWriteMetrics != nil {
		app.promWriteMetrics.Unregister(app.PromRegisterer)
		app.promWriteMetrics = nil
	}
}
