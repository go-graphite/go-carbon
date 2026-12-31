package mimirblocks

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net/url"
	"strings"
	"sync/atomic"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/go-graphite/go-carbon/internal/s3store"
)

const maxObjectRead = 64 << 20

// S3Bucket confines read-only object access to one configured prefix.
type S3Bucket struct {
	client               *s3.Client
	bucket               string
	prefix               string
	namespace            string
	mimirSparseHits      atomic.Uint64
	mimirSparseFallbacks atomic.Uint64
}

var _ Bucket = (*S3Bucket)(nil)

// NewS3Bucket opens a prefix using the caller's connection and credentials.
func NewS3Bucket(ctx context.Context, cfg s3store.Config, bucket, prefix string) (*S3Bucket, error) {
	if strings.TrimSpace(bucket) == "" || strings.ContainsAny(bucket, "/\\:\x00") {
		return nil, errors.New("S3 bucket name is required")
	}
	if _, err := objectName(prefix); err != nil {
		return nil, fmt.Errorf("S3 tenant prefix: %w", err)
	}
	if cfg.Endpoint != "" {
		u, err := url.Parse(cfg.Endpoint)
		if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" ||
			u.Fragment != "" || (u.Scheme != "https" && u.Scheme != "http") {
			return nil, errors.New("S3 endpoint must be an HTTP(S) URL")
		}
	}
	client, err := s3store.NewDefaultClient(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &S3Bucket{client: client, bucket: bucket, prefix: prefix + "/",
		namespace: strings.Join([]string{cfg.Endpoint, cfg.Region, bucket, prefix}, "\x00")}, nil
}

func objectError(err error) error {
	var api smithy.APIError
	if errors.As(err, &api) {
		switch api.ErrorCode() {
		case "NoSuchKey", "NotFound", "404":
			return requiredBlockObject(fmt.Errorf("%w: %w", fs.ErrNotExist, err))
		}
	}
	return err
}

func (b *S3Bucket) Get(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.get(ctx, key, "", offset, length)
}

func (b *S3Bucket) get(ctx context.Context, key, etag string, offset, length int64) ([]byte, error) {
	return b.getRange(ctx, key, etag, offset, length, nil)
}

// getRange can capture the identity of the object that served a range. This
// lets an initial range read establish the same pin as HeadObject.
func (b *S3Bucket) getRange(ctx context.Context, key, etag string, offset, length int64, info *objectInfo) ([]byte, error) {
	if _, err := objectName(key); err != nil {
		return nil, err
	}
	if offset < 0 || length > maxObjectRead || length > 0 && offset > math.MaxInt64-(length-1) {
		return nil, errors.New("invalid or oversized object range")
	}
	var span string
	switch {
	case length == 0:
		_, err := b.Size(ctx, key)
		return nil, err
	case length > 0:
		span = boundedObjectRange(offset, length)
	case offset > 0:
		span = fmt.Sprintf("bytes=%d-", offset)
	}
	out, err := b.readObject(ctx, key, etag, span)
	if err != nil {
		var api smithy.APIError
		if span != "" && errors.As(err, &api) && api.ErrorCode() == "InvalidRange" {
			return nil, ctx.Err()
		}
		return nil, objectError(err)
	}
	defer out.Body.Close()

	limit := int64(maxObjectRead)
	if span != "" {
		var start, end, size int64
		cr := aws.ToString(out.ContentRange)
		if _, err := fmt.Sscanf(cr, "bytes %d-%d/%d", &start, &end, &size); err != nil ||
			cr != fmt.Sprintf("bytes %d-%d/%d", start, end, size) ||
			start != offset || end < start || end >= size ||
			(length > 0 && end != min(offset+length-1, size-1)) ||
			(length < 0 && end != size-1) || end-start >= maxObjectRead {
			return nil, errors.New("invalid S3 content range")
		}
		limit = end - start + 1
		if info != nil {
			*info = objectInfo{size: size, etag: aws.ToString(out.ETag)}
		}
	}
	if out.ContentLength != nil && (*out.ContentLength > limit ||
		span != "" && *out.ContentLength != limit) {
		return nil, errors.New("invalid S3 content length")
	}
	if out.ContentLength != nil {
		size := *out.ContentLength
		if size < 0 {
			return nil, errors.New("negative S3 content length")
		}
		data := make([]byte, int(size))
		if _, err := io.ReadFull(out.Body, data); err != nil {
			return nil, err
		}
		if err := checkObjectEOF(out.Body); err != nil {
			return nil, err
		}
		return data, nil
	}
	data, err := io.ReadAll(io.LimitReader(out.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit || span != "" && int64(len(data)) != limit {
		return nil, errors.New("S3 body does not match object range")
	}
	return data, nil
}

func boundedObjectRange(offset, length int64) string {
	return fmt.Sprintf("bytes=%d-%d", offset, offset+length-1)
}

func (b *S3Bucket) readObject(ctx context.Context, key, etag, span string) (*s3.GetObjectOutput, error) {
	in := &s3.GetObjectInput{Bucket: aws.String(b.bucket), Key: aws.String(b.prefix + key)}
	if etag != "" {
		in.IfMatch = aws.String(etag)
	}
	if span != "" {
		in.Range = aws.String(span)
	}
	return b.client.GetObject(ctx, in)
}

// Read through EOF for SDK checksum validation and reject excess data.
func checkObjectEOF(body io.Reader) error {
	var extra [1]byte
	_, err := io.ReadFull(body, extra[:])
	switch err {
	case io.EOF:
		return nil
	case nil:
		return errors.New("S3 body exceeds content length")
	default:
		return err
	}
}

type objectInfo struct {
	size int64
	etag string
}

func (b *S3Bucket) head(ctx context.Context, key string) (objectInfo, error) {
	if _, err := objectName(key); err != nil {
		return objectInfo{}, err
	}
	out, err := b.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b.bucket), Key: aws.String(b.prefix + key)})
	if err != nil {
		return objectInfo{}, objectError(err)
	}
	if out.ContentLength == nil || *out.ContentLength < 0 {
		return objectInfo{}, errors.New("invalid S3 object size")
	}
	return objectInfo{size: *out.ContentLength, etag: aws.ToString(out.ETag)}, nil
}

func (b *S3Bucket) Size(ctx context.Context, key string) (int64, error) {
	info, err := b.head(ctx, key)
	return info.size, err
}

func (b *S3Bucket) List(ctx context.Context, prefix string) ([]string, error) {
	full := b.prefix
	if prefix != "" {
		subdir := strings.TrimSuffix(prefix, "/")
		if _, err := objectName(subdir); err != nil {
			return nil, err
		}
		full += subdir + "/"
	}
	p := s3.NewListObjectsV2Paginator(b.client, &s3.ListObjectsV2Input{
		Bucket: aws.String(b.bucket), Prefix: aws.String(full),
	})
	var keys []string
	var bytes int64
	seen := make(map[string]bool)
	for p.HasMorePages() {
		out, err := p.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		if aws.ToBool(out.IsTruncated) {
			token := aws.ToString(out.NextContinuationToken)
			if token == "" || seen[token] {
				return nil, errors.New("invalid or repeated S3 continuation token")
			}
			seen[token] = true
			bytes += int64(len(token)) + 64
		}
		for _, object := range out.Contents {
			key := aws.ToString(object.Key)
			if !strings.HasPrefix(key, full) {
				return nil, errors.New("S3 response contains a key outside the requested prefix")
			}
			bytes += int64(len(key)) + 32
			if !strings.HasSuffix(key, "/") {
				keys = append(keys, strings.TrimPrefix(key, b.prefix))
			}
		}
		if bytes > maxObjectRead {
			return nil, errors.New("S3 inventory exceeds metadata budget")
		}
	}
	return keys, nil
}
