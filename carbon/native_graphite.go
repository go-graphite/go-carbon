package carbon

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2read"
)

type v2GraphiteReadConfig struct {
	GraphiteRead   bool
	GraphitePath   string
	GraphiteListen string
}

func (cfg *Config) graphiteReadConfig() v2GraphiteReadConfig {
	if cfg.V2 == nil || !cfg.V2.GraphiteRead {
		return v2GraphiteReadConfig{}
	}
	return v2GraphiteReadConfig{cfg.V2.GraphiteRead, cfg.V2.GraphitePath, cfg.V2.GraphiteListen}
}

func validateV2GraphiteRead(cfg *Config) error {
	v := cfg.graphiteReadConfig()
	if !v.GraphiteRead {
		return nil
	}
	switch {
	case !filepath.IsAbs(v.GraphitePath):
		return errors.New("v2.graphite-path must be absolute")
	case !cfg.Carbonserver.Enabled:
		return errors.New("v2.graphite-read requires carbonserver")
	case cfg.PrometheusReadOnly():
		return errors.New("v2.graphite-read cannot share a listener with v2.prom-read-only")
	}
	return nil
}

type v2GraphiteRead struct {
	owner  *v2daemon.Store
	reader *v2read.Reader
}

func openV2GraphiteRead(root string) (*v2GraphiteRead, error) {
	owner, reader, err := v2daemon.OpenServing(context.Background(), root)
	if err != nil {
		return nil, fmt.Errorf("open native Graphite archive: %w", err)
	}
	return &v2GraphiteRead{owner: owner, reader: reader}, nil
}

func (v *v2GraphiteRead) listen(address string) error {
	if address == "" {
		return nil
	}
	if _, err := v.owner.Listen(context.Background(), address, nil); err != nil {
		return fmt.Errorf("start native Graphite intake: %w", err)
	}
	return nil
}

func (v *v2GraphiteRead) close() error {
	return errors.Join(v.reader.Close(), v.owner.Close())
}
