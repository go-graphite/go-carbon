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

	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
	"github.com/go-graphite/go-carbon/internal/s3store"
)

type s3Flags struct {
	bucket, prefix, cache, region, endpoint string
	pathStyle                               bool
}

func (s *s3Flags) bind(flags *flag.FlagSet) {
	flags.StringVar(&s.bucket, "bucket", "", "existing S3 ruler bucket name")
	flags.StringVar(&s.prefix, "storage-prefix", "", "optional alphanumeric Mimir S3 storage prefix")
	flags.StringVar(&s.cache, "cache-dir", "", "private directory for an optional ETag-revalidated rule cache")
	flags.StringVar(&s.region, "s3-region", "", "S3 region (defaults to AWS_REGION or AWS_DEFAULT_REGION)")
	flags.StringVar(&s.endpoint, "s3-endpoint", "", "custom S3 endpoint URL")
	flags.BoolVar(&s.pathStyle, "s3-path-style", false, "use path-style S3 addressing")
}

func (s s3Flags) validate(command, dir string) error {
	if (s.bucket == "") == (dir == "") {
		return fmt.Errorf("%s requires exactly one of -bucket-dir DIR or -bucket NAME", command)
	}
	if s.bucket == "" && (s.prefix != "" || s.cache != "" || s.region != "" || s.endpoint != "" || s.pathStyle) {
		return errors.New("S3 options require -bucket NAME")
	}
	if s.endpoint != "" {
		endpoint, err := url.Parse(s.endpoint)
		if err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") ||
			endpoint.Hostname() == "" || endpoint.User != nil || endpoint.ForceQuery ||
			endpoint.RawQuery != "" || endpoint.Fragment != "" {
			return errors.New("-s3-endpoint must be an HTTP(S) URL without user info, query or fragment")
		}
	}
	return nil
}

func (s s3Flags) open(ctx context.Context) (*rulestore.S3, error) {
	client, err := s.client(ctx)
	if err != nil {
		return nil, err
	}
	return rulestore.OpenS3(client, s.bucket, s.prefix, s.cache)
}

func (s s3Flags) client(ctx context.Context) (*s3.Client, error) {
	region := cmp.Or(s.region, os.Getenv("AWS_REGION"), os.Getenv("AWS_DEFAULT_REGION"))
	if region == "" {
		return nil, errors.New("-bucket requires -s3-region, AWS_REGION or AWS_DEFAULT_REGION")
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	client, err := s3store.NewDefaultClient(ctx, s3store.Config{
		Region: region, Endpoint: s.endpoint, PathStyle: s.pathStyle,
	})
	if err != nil {
		return nil, fmt.Errorf("configure rule S3 client: %w", err)
	}
	return client, nil
}
