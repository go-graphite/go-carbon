package carbon

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/go-graphite/go-carbon/carbonserver"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
)

type v2Config struct {
	Enabled                bool             `toml:"enabled"`
	PromReadOnly           bool             `toml:"prom-read-only"`
	PromPartsPath          string           `toml:"prom-parts-path"`
	PromMmapIndexDir       string           `toml:"prom-mmap-index-dir"`
	PromUseImportedIndexes bool             `toml:"prom-use-imported-indexes"`
	PromSelectWorkers      int              `toml:"prom-select-workers"`
	PromRowReadBytes       int              `toml:"prom-row-read-bytes"`
	PromLabelResidentBytes int64            `toml:"prom-label-resident-bytes"`
	PromSparseIndexMinAge  *Duration        `toml:"prom-sparse-index-min-age"`
	PromIndexReceiptDir    string           `toml:"prom-index-receipt-dir"`
	PromPostingsCacheBytes int64            `toml:"prom-postings-cache-bytes"`
	PromBlocksCacheBytes   int64            `toml:"prom-blocks-cache-bytes"`
	PromQuery              *promQueryConfig `toml:"prom-query"`
}

type promQueryConfig struct {
	prom.QueryLimits
	OverridesFile string `toml:"overrides-file"`
}

func (cfg *Config) promReadOnly() bool {
	return cfg.V2 != nil && cfg.V2.Enabled && cfg.V2.PromReadOnly
}

func (v *v2Config) promReaderOptions() prompart.ReaderOptions {
	options := prompart.ReaderOptions{
		PostingsCacheBytes: v.PromPostingsCacheBytes,
		BlocksCacheBytes:   v.PromBlocksCacheBytes,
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
	v := cfg.V2
	if v == nil {
		return nil
	}
	options := v.promReaderOptions()
	if err := options.Validate(); err != nil {
		return err
	}
	if !v.Enabled && !v.PromReadOnly && v.PromPartsPath == "" && v.PromQuery == nil &&
		v.PromPostingsCacheBytes == 0 && v.PromBlocksCacheBytes == 0 && v.PromMmapIndexDir == "" &&
		!v.PromUseImportedIndexes && v.PromIndexReceiptDir == "" && options.SparseIndexMinAge == 0 &&
		options.SelectWorkers == 0 && options.RowReadBytes == 0 && options.LabelResidentBytes == 0 {
		return nil
	}
	if !cfg.promReadOnly() {
		return errors.New("v2 requires both enabled and prom-read-only")
	}
	if !filepath.IsAbs(v.PromPartsPath) {
		return errors.New("v2.prom-parts-path must be absolute")
	}
	if !cfg.Carbonserver.Enabled {
		return errors.New("v2.prom-read-only requires carbonserver")
	}
	if cfg.Whisper.Enabled || cfg.Whisper.StorageBackend == "pebble-chunk" ||
		cfg.Tcp != nil && cfg.Tcp.Enabled || cfg.Udp != nil && cfg.Udp.Enabled ||
		cfg.Pickle != nil && cfg.Pickle.Enabled || len(cfg.Receiver) != 0 ||
		cfg.Grpc.Enabled || cfg.Carbonserver.Grpc.Enabled || cfg.Carbonlink.Enabled ||
		cfg.Tags.Enabled || cfg.Buckyd.Enabled || cfg.Dump.Enabled || cfg.Dump.HandoffSupervisor ||
		cfg.Dump.StoreInputHandoff || cfg.InputLog.Enabled {
		return errors.New("v2.prom-read-only requires disabling classic storage, receivers, tags, buckyd, dump, and input-log")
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
	parts, err := prompart.OpenReaderWithOptions(context.Background(), config.PromPartsPath, config.promReaderOptions())
	if err != nil {
		return fmt.Errorf("open sealed Prometheus inventory: %w", err)
	}

	conf := app.Config.Carbonserver
	listener := carbonserver.NewCarbonserverListener(nil)
	listener.SetPromParts(parts)
	listener.SetPromQueryLimits(policy)
	listener.SetReadTimeout(conf.ReadTimeout.Value())
	listener.SetIdleTimeout(conf.IdleTimeout.Value())
	listener.SetWriteTimeout(conf.WriteTimeout.Value())
	listener.SetRequestTimeout(conf.RequestTimeout.Value())
	app.Carbonserver = listener // Start's failure cleanup owns it from here.
	return listener.Listen(conf.Listen)
}
