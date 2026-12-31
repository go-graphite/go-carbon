package prompart

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/oklog/ulid/v2"
)

const (
	blockCommitRoot = "prom-pub-v1/committed-blocks/"
	sealCommitRoot  = "prom-pub-v1/committed-seals/"
	maxS3Uploads    = 16
)

func validBlockUploadsPrefix(prefix string) bool {
	return prefix != "" && len(prefix) <= 160 &&
		strings.Trim(prefix, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_") == ""
}

func uploadConflict(err error) bool {
	var api smithy.APIError
	return errors.As(err, &api) && (api.ErrorCode() == "PreconditionFailed" || api.ErrorCode() == "ConditionalRequestConflict")
}

func (s *s3ReadSource) readUploadSlot(ctx context.Context, key string) (v2part.Digest, error) {
	var pin v2part.Digest
	body, err := s.get(ctx, key, 0, 0, int64(len(pin)))
	if err != nil {
		return pin, err
	}
	raw, err := io.ReadAll(io.LimitReader(body, int64(len(pin))+1))
	if err = closeS3Body(body, err); err != nil {
		return pin, err
	}
	if len(raw) != len(pin) || v2part.Digest(raw) == pin {
		return pin, fmt.Errorf("%w: invalid Prometheus upload commit %q", ErrS3Corrupt, key)
	}
	return v2part.Digest(raw), nil
}

func (s *s3ReadSource) listUploadSlots(ctx context.Context, prefix string, seal bool) ([]string, error) {
	pages := s3.NewListObjectsV2Paginator(s.client, &s3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket), Prefix: aws.String(prefix),
	}, func(o *s3.ListObjectsV2PaginatorOptions) { o.StopOnDuplicateToken = true })
	var keys []string
	for pages.HasMorePages() {
		call, cancel := context.WithTimeout(ctx, s.timeout)
		page, err := pages.NextPage(call)
		cancel()
		if err != nil {
			return nil, fmt.Errorf("list committed Prometheus publications: %w", err)
		}
		if aws.ToBool(page.IsTruncated) && (!pages.HasMorePages() || aws.ToString(page.NextContinuationToken) == "") {
			return nil, fmt.Errorf("%w: invalid pagination for %q", ErrS3Corrupt, prefix)
		}
		for _, obj := range page.Contents {
			key := aws.ToString(obj.Key)
			if seal && key == prefix+catalogRetiredMarker {
				return nil, ErrS3CatalogCoverage
			}
			rest, found := strings.CutPrefix(key, prefix)
			owner, id, split := strings.Cut(rest, "/")
			if !found || !split || !validPublicationKey(owner, id, seal) {
				return nil, fmt.Errorf("%w: invalid publication key %q", ErrS3Corrupt, key)
			}
			keys = append(keys, key)
		}
	}
	return keys, nil
}

func validPublicationKey(owner, id string, seal bool) bool {
	width := 64
	if seal {
		width = len(v2part.PartID{}) * 2
	}
	if len(owner) != width || strings.Trim(owner, "0123456789abcdef") != "" {
		return false
	}
	if seal {
		last, err := strconv.ParseUint(id, 10, 64)
		return err == nil && last != 0 && sealSequence(last) == id
	}
	parsed, err := ulid.ParseStrict(id)
	return err == nil && parsed.String() == id
}

func sealSequence(n uint64) string { return fmt.Sprintf("%020d", n) }
