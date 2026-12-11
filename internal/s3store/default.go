package s3store

import (
	"context"
	"errors"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// NewDefaultClient uses the SDK credential chain if the caller omits a provider.
func NewDefaultClient(ctx context.Context, cfg Config) (*s3.Client, error) {
	if cfg.Region == "" {
		return nil, errors.New("S3 region is required")
	}
	if cfg.Credentials == nil {
		resolved, err := config.LoadDefaultConfig(ctx, config.WithRegion(cfg.Region))
		if err != nil {
			return nil, err
		}
		cfg.Credentials = resolved.Credentials
	}
	return NewClient(cfg)
}
