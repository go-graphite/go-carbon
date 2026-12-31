package carbon

import (
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/s3store"
)

type promJournalS3Config struct {
	Bucket          string    `toml:"bucket"`
	Prefix          string    `toml:"prefix"`
	Region          string    `toml:"region"`
	Endpoint        string    `toml:"endpoint,omitempty"`
	PathStyle       bool      `toml:"path-style,omitempty"`
	RequireExisting bool      `toml:"require-existing,omitempty"`
	RequestTimeout  *Duration `toml:"request-timeout,omitempty"`
	GroupWindow     *Duration `toml:"group-window,omitempty"`
	GroupMaxBytes   int       `toml:"group-max-bytes,omitempty"`
	GroupPipeline   bool      `toml:"group-pipeline,omitempty"`
}

func (s *promJournalS3Config) journalConfig() *prompart.IntakeJournalConfig {
	if s == nil {
		return nil
	}
	cfg := &prompart.IntakeJournalConfig{
		Bucket: s.Bucket, Prefix: s.Prefix, RequireExisting: s.RequireExisting,
		Client:        s3store.Config{Region: s.Region, Endpoint: s.Endpoint, PathStyle: s.PathStyle},
		GroupMaxBytes: s.GroupMaxBytes,
		GroupPipeline: s.GroupPipeline,
	}
	if s.RequestTimeout != nil {
		cfg.Timeout = s.RequestTimeout.Value()
	}
	if s.GroupWindow != nil {
		cfg.GroupWindow = s.GroupWindow.Value()
	}
	return cfg
}
