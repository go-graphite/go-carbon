package carbon

import (
	"errors"
	"path/filepath"

	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/s3store"
	"github.com/go-graphite/go-carbon/mimirblocks"
)

type promHistoryS3Config struct {
	Bucket                  string    `toml:"bucket"`
	Prefix                  string    `toml:"prefix"`
	Region                  string    `toml:"region"`
	Endpoint                string    `toml:"endpoint"`
	PathStyle               bool      `toml:"path-style"`
	CacheDir                string    `toml:"cache-dir"`
	HeaderCacheBytes        int64     `toml:"header-cache-bytes"`
	PageCacheBytes          int64     `toml:"page-cache-bytes"`
	DiskPageCacheBytes      int64     `toml:"disk-page-cache-bytes"`
	IndexSectionsCacheBytes int64     `toml:"index-sections-cache-bytes"`
	StartupTimeout          *Duration `toml:"startup-timeout"`
}

func (c promHistoryTenantConfig) validate() error {
	if err := mimirblocks.ValidateLookupCacheBytes(c.IndexLookupCacheBytes); err != nil {
		return err
	}
	if c.StartupHeaderPrepareTimeout != nil && c.StartupHeaderPrepareTimeout.Value() <= 0 {
		return errors.New("startup-header-prepare-timeout must be positive")
	}
	if c.S3 == nil {
		if !filepath.IsAbs(c.FileBucket) {
			return errors.New("file-bucket must be absolute")
		}
		return nil
	}
	if c.FileBucket != "" {
		return errors.New("file-bucket and s3 are mutually exclusive")
	}
	if c.S3.StartupTimeout != nil && c.S3.StartupTimeout.Value() <= 0 {
		return errors.New("s3 startup-timeout must be positive")
	}
	return c.source().S3Bucket.Validate()
}

func (c promHistoryTenantConfig) source() prompart.HistorySource {
	source := prompart.HistorySource{FileBucket: c.FileBucket, CutoverMS: c.CutoverMS, IndexLookupCacheBytes: c.IndexLookupCacheBytes}
	if c.StartupHeaderPrepareTimeout != nil {
		source.StartupTimeout = c.StartupHeaderPrepareTimeout.Value()
	}
	if c.S3 == nil {
		return source
	}
	s := c.S3
	cfg := &mimirblocks.S3Config{
		Client: s3store.Config{Region: s.Region, Endpoint: s.Endpoint, PathStyle: s.PathStyle},
		Bucket: s.Bucket, Prefix: s.Prefix, CacheDir: s.CacheDir,
		HeaderCacheBytes: s.HeaderCacheBytes, PageCacheBytes: s.PageCacheBytes, DiskPageCacheBytes: s.DiskPageCacheBytes,
		IndexSectionsCacheBytes: s.IndexSectionsCacheBytes,
	}
	if s.StartupTimeout != nil {
		cfg.StartupTimeout = s.StartupTimeout.Value()
	}
	source.S3Bucket = cfg
	return source
}
