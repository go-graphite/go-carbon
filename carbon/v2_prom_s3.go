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
	Bucket           string            `toml:"bucket"`
	Region           string            `toml:"region"`
	Endpoint         string            `toml:"endpoint"`
	PathStyle        bool              `toml:"path-style"`
	Manifests        map[string]string `toml:"manifests"`
	QueryReadWorkers int               `toml:"query-read-workers"`
	ConcurrentGets   int               `toml:"concurrent-gets"`
	StartupTimeout   *Duration         `toml:"startup-timeout"`
	RequestTimeout   *Duration         `toml:"request-timeout"`
	CachePath        string            `toml:"cache-path"`
	CacheBytes       int64             `toml:"cache-bytes"`
}

func (s *promPartsS3Config) readerConfig() prompart.S3ReadConfig {
	cfg := prompart.S3ReadConfig{
		Bucket: s.Bucket, Manifests: s.Manifests, ConcurrentGets: s.ConcurrentGets,
		CachePath: s.CachePath, CacheBytes: s.CacheBytes,
		QueryReadWorkers: s.QueryReadWorkers,
		Client:           s3store.Config{Region: s.Region, Endpoint: s.Endpoint, PathStyle: s.PathStyle},
	}
	if s.StartupTimeout != nil {
		cfg.StartupTimeout = s.StartupTimeout.Value()
	}
	if s.RequestTimeout != nil {
		cfg.RequestTimeout = s.RequestTimeout.Value()
	}
	return cfg
}

func (v *v2Config) openPromParts(ctx context.Context) (*prompart.Reader, error) {
	if v.PromPartsS3 != nil {
		key, secret := os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY")
		if key == "" || secret == "" {
			return nil, errors.New("Prometheus S3 inventory requires AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY")
		}
		cfg := v.PromPartsS3.readerConfig()
		cfg.Client.Credentials = credentials.NewStaticCredentialsProvider(key, secret, os.Getenv("AWS_SESSION_TOKEN"))
		return prompart.OpenS3Reader(ctx, cfg, v.promReaderOptions())
	}
	if v.PromPartsPath != "" {
		return prompart.OpenReaderWithOptions(ctx, v.PromPartsPath, v.promReaderOptions())
	}
	return nil, nil
}
