package carbon

import (
	"context"
	"errors"
	"os"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/s3store"
)

type promPartsS3Config struct {
	Bucket                string            `toml:"bucket"`
	Region                string            `toml:"region"`
	Endpoint              string            `toml:"endpoint"`
	PathStyle             bool              `toml:"path-style"`
	Manifests             map[string]string `toml:"manifests"`
	BlockUploadsPrefix    string            `toml:"block-uploads-prefix"`
	CatalogPrefix         string            `toml:"managed-retention-catalog-prefix,omitempty"`
	RequireManagedCompact bool              `toml:"require-managed-compact,omitempty"`
	RefreshInterval       *Duration         `toml:"refresh-interval"`
	ConcurrentPuts        int               `toml:"concurrent-puts"`
	QueryReadWorkers      int               `toml:"query-read-workers"`
	ConcurrentGets        int               `toml:"concurrent-gets"`
	StartupTimeout        *Duration         `toml:"startup-timeout"`
	RequestTimeout        *Duration         `toml:"request-timeout"`
	CachePath             string            `toml:"cache-path"`
	CacheBytes            int64             `toml:"cache-bytes"`
	CacheIntakeSealsOnly  bool              `toml:"cache-intake-seals-only"`
}

func (s *promPartsS3Config) readerConfig() prompart.S3ReadConfig {
	cfg := prompart.S3ReadConfig{
		Bucket: s.Bucket, Manifests: s.Manifests, ConcurrentGets: s.ConcurrentGets, BlockUploadsPrefix: s.BlockUploadsPrefix,
		CatalogPrefix: s.CatalogPrefix, RequireManagedCompact: s.RequireManagedCompact,
		CachePath: s.CachePath, CacheBytes: s.CacheBytes, CacheIntakeSealsOnly: s.CacheIntakeSealsOnly,
		QueryReadWorkers: s.QueryReadWorkers,
		Client:           s3store.Config{Region: s.Region, Endpoint: s.Endpoint, PathStyle: s.PathStyle},
	}
	if s.StartupTimeout != nil {
		cfg.StartupTimeout = s.StartupTimeout.Value()
	}
	if s.RequestTimeout != nil {
		cfg.RequestTimeout = s.RequestTimeout.Value()
	}
	if s.RefreshInterval != nil {
		cfg.RefreshInterval = s.RefreshInterval.Value()
	}
	return cfg
}

func (v *v2Config) openPromParts(ctx context.Context) (*prompart.Reader, error) {
	if v.PromPartsS3 != nil {
		cfg := v.PromPartsS3.readerConfig()
		if err := setPromPartsS3Credentials(&cfg); err != nil {
			return nil, err
		}
		return prompart.OpenS3Reader(ctx, cfg, v.promReaderOptions())
	}
	if v.PromPartsPath != "" {
		return prompart.OpenReaderWithOptions(ctx, v.PromPartsPath, v.promReaderOptions())
	}
	return nil, nil
}

func setPromPartsS3Credentials(cfg *prompart.S3ReadConfig) error {
	key, secret := os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY")
	if key == "" || secret == "" {
		return errors.New("Prometheus S3 inventory requires AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY")
	}
	cfg.Client.Credentials = credentials.NewStaticCredentialsProvider(key, secret, os.Getenv("AWS_SESSION_TOKEN"))
	return nil
}

func (s *promPartsS3Config) uploadConfig() prompart.S3BlockUploadConfig {
	return prompart.S3BlockUploadConfig{Read: s.readerConfig(), ConcurrentPuts: s.ConcurrentPuts}
}
