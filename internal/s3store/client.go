package s3store

import (
	"errors"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go/middleware"
)

// Config holds the connection settings for an S3 client. An empty Endpoint
// uses the SDK's regional endpoint. HTTPClient can reuse the caller's
// transport and timeout settings. A nil HTTPClient uses the SDK default.
type Config struct {
	Endpoint    string
	Region      string
	PathStyle   bool
	Credentials aws.CredentialsProvider
	HTTPClient  aws.HTTPClient
	APIOptions  []func(*middleware.Stack) error
}

// NewClient constructs an S3 client with an explicit region and credentials.
func NewClient(cfg Config) (*s3.Client, error) {
	if cfg.Region == "" {
		return nil, errors.New("S3 region is required")
	}
	if cfg.Credentials == nil {
		return nil, errors.New("S3 credentials provider is required")
	}

	return s3.NewFromConfig(aws.Config{
		Region:      cfg.Region,
		Credentials: cfg.Credentials,
		HTTPClient:  cfg.HTTPClient,
	}, func(o *s3.Options) {
		o.UsePathStyle = cfg.PathStyle
		o.APIOptions = append(o.APIOptions, cfg.APIOptions...)
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
		}
	}), nil
}
