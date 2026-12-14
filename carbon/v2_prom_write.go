package carbon

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2daemon"
	promreceiver "github.com/go-graphite/go-carbon/receiver/prometheus"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

type promWriteConfig struct {
	promreceiver.Options
	OutOfOrderWindow *Duration `toml:"out-of-order-time-window,omitempty"`
}

// PrometheusWritable reports whether this daemon owns the RW1 intake and store.
func (cfg *Config) PrometheusWritable() bool {
	return cfg.V2 != nil && cfg.V2.Prometheus != nil
}

func validateV2PromWritable(cfg *Config) error {
	v := cfg.V2
	p := v.Prometheus
	if p == nil || !v.Enabled || v.Mode != "v2-only" || p.Listen == "" {
		return errors.New("writable Prometheus requires v2.enabled, mode = v2-only and v2.prometheus.listen")
	}
	if !filepath.IsAbs(v.Path) {
		return errors.New("writable Prometheus v2.path must be absolute")
	}
	if v.SealInterval != nil && v.SealInterval.Value() <= 0 || v.SealMaxRows < 0 ||
		p.OutOfOrderWindow != nil && p.OutOfOrderWindow.Value() < 0 {
		return errors.New("invalid writable Prometheus seal or out-of-order setting")
	}
	if v.PromReadOnly || v.PromPartsPath != "" || v.PromPartsS3 != nil || v.PromHistory != nil ||
		v.GraphiteRead || v.MirrorWrites == "shadow" {
		return errors.New("writable Prometheus requires a dedicated native owner")
	}
	if v.PromMmapIndexDir != "" || v.PromUseImportedIndexes || v.PromIndexReceiptDir != "" || v.PromSparseIndexMinAge != nil {
		return errors.New("imported index settings require a sealed Prometheus inventory")
	}
	if v.PromQuery != nil {
		if v.PromQuery.AuxiliaryEnabled {
			return errors.New("Prometheus auxiliary routes require a sealed Prometheus inventory")
		}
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

func (app *App) startV2PromWritable() error {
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
	cfg := v2daemon.PrometheusConfig{Path: v.Path, SealMaxRows: v.SealMaxRows, Reader: v.promReaderOptions()}
	if v.SealInterval != nil {
		cfg.SealInterval = v.SealInterval.Value()
	}
	if options.OutOfOrderWindow != nil {
		cfg.OutOfOrderWindow = options.OutOfOrderWindow.Value()
	}
	owner, err := v2daemon.OpenPrometheusStore(context.Background(), cfg)
	if err != nil {
		return err
	}
	app.promWriteOwner = owner
	if err := app.startPromCarbonserver(owner.Reader(), nil, policy); err != nil {
		return err
	}
	app.promWriteReceiver, err = promreceiver.New(options.Options, owner)
	return err
}

func (app *App) stopV2PromWritable() {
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
}
