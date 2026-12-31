package carbon

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/go-graphite/go-carbon/carbonserver"
	"github.com/go-graphite/go-carbon/internal/blockupload"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon"
)

type promBlockUploadConfig struct {
	Listen    string    `toml:"listen"`
	Tenants   []string  `toml:"tenants"`
	Retention *Duration `toml:"retention,omitempty"`
}

func (c *promBlockUploadConfig) validate() error {
	if c == nil {
		return nil
	}
	host, port, err := net.SplitHostPort(c.Listen)
	if err != nil || host == "" || port == "" || len(c.Tenants) == 0 {
		return errors.New("v2.prometheus.block-upload requires an explicit listen address and tenant allowlist")
	}
	if c.Retention != nil && c.Retention.Value() < 0 {
		return errors.New("v2.prometheus.block-upload retention cannot be negative")
	}
	for _, tenant := range c.Tenants {
		if err := blockupload.ValidateTenant(tenant); err != nil {
			return fmt.Errorf("v2.prometheus.block-upload allowlist: %w", err)
		}
	}
	return nil
}

type promBlockUpload struct {
	http     *http.Server
	uploader *blockupload.Server
}

func (app *App) startPromBlockUpload(opt *promBlockUploadConfig, cfg v2daemon.PrometheusConfig) error {
	if opt == nil {
		return nil
	}
	var retention time.Duration
	if opt.Retention != nil {
		retention = opt.Retention.Value()
	}
	upload := blockupload.New(cfg.Path, retention, opt.Tenants, cfg.Cutover, app.promWriteOwner.UploadedBlocks())
	if err := upload.Resume(); err != nil {
		upload.Close()
		return fmt.Errorf("resume Prometheus block uploads: %w", err)
	}
	server, err := carbonserver.ListenPromBlockUpload(opt.Listen, upload)
	if err != nil {
		upload.Close()
		return fmt.Errorf("listen for Prometheus block uploads: %w", err)
	}
	app.promBlockUpload = &promBlockUpload{http: server, uploader: upload}
	return nil
}

func (app *App) stopPromBlockUpload() {
	if upload := app.promBlockUpload; upload != nil {
		_ = upload.http.Close()
		upload.uploader.Close()
		app.promBlockUpload = nil
	}
}
