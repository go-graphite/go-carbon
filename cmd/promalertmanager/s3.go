package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"time"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
	"github.com/go-graphite/go-carbon/internal/promalertmanager/amruntime"
	"github.com/go-graphite/go-carbon/internal/s3store"
)

type s3Options struct {
	bucket, prefix, region, endpoint string
	pathStyle                        bool
}

func (s *s3Options) bind(flags *flag.FlagSet) {
	flags.StringVar(&s.bucket, "bucket", "", "existing S3 Alertmanager bucket name")
	flags.StringVar(&s.prefix, "storage-prefix", "", "optional alphanumeric Mimir S3 storage prefix")
	flags.StringVar(&s.region, "s3-region", "", "S3 region (defaults to AWS_REGION or AWS_DEFAULT_REGION)")
	flags.StringVar(&s.endpoint, "s3-endpoint", "", "custom S3 endpoint URL")
	flags.BoolVar(&s.pathStyle, "s3-path-style", false, "use path-style S3 addressing")
}

func (s s3Options) open(ctx context.Context, timeout time.Duration, operator *amruntime.OperatorOptions) (*alertstore.S3, error) {
	region := cmp.Or(s.region, os.Getenv("AWS_REGION"), os.Getenv("AWS_DEFAULT_REGION"))
	if region == "" {
		return nil, errors.New("-bucket requires -s3-region, AWS_REGION or AWS_DEFAULT_REGION")
	}
	if s.endpoint != "" {
		endpoint, err := url.Parse(s.endpoint)
		if err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") ||
			endpoint.Hostname() == "" || endpoint.User != nil || endpoint.ForceQuery ||
			endpoint.RawQuery != "" || endpoint.Fragment != "" {
			return nil, errors.New("-s3-endpoint must be an HTTP(S) URL without user info, query or fragment")
		}
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	client, err := s3store.NewDefaultClient(ctx, s3store.Config{
		Region: region, Endpoint: s.endpoint, PathStyle: s.pathStyle,
	})
	if err != nil {
		return nil, fmt.Errorf("configure Alertmanager S3 client: %w", err)
	}
	bucket, err := alertstore.OpenS3(client, s.bucket, s.prefix, timeout)
	if err == nil && operator != nil {
		operator.ListTenants = s3OperatorTenants(client, s.bucket, s.prefix)
	}
	return bucket, err
}
