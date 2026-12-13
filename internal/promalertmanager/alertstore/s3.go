package alertstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// S3 uses the same keys as the filesystem store. Version reads always reach
// the authoritative bucket.
type S3 struct {
	client  *s3.Client
	bucket  string
	prefix  string
	timeout time.Duration
}

var _ ConditionalBucket = (*S3)(nil)

func OpenS3(client *s3.Client, bucket, prefix string, timeout time.Duration) (*S3, error) {
	if client == nil || bucket == "" || timeout <= 0 {
		return nil, errors.New("Alertmanager S3 store needs a client, bucket and positive timeout")
	}
	for _, char := range prefix {
		if !strings.ContainsRune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789", char) {
			return nil, errors.New("S3 storage prefix must contain only ASCII letters and digits")
		}
	}
	if prefix != "" {
		prefix += "/"
	}
	return &S3{client: client, bucket: bucket, prefix: prefix, timeout: timeout}, nil
}

func (b *S3) Get(ctx context.Context, key string) ([]byte, error) {
	body, _, err := b.GetVersion(ctx, key)
	return body, err
}

func (b *S3) GetVersion(ctx context.Context, key string) ([]byte, string, error) {
	ctx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()
	if err := checkKey(ctx, key); err != nil {
		return nil, "", err
	}
	object, err := b.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: &b.bucket, Key: aws.String(b.prefix + key),
	})
	if s3Status(err, http.StatusNotFound) {
		return nil, "", ErrNotFound
	}
	if err != nil {
		return nil, "", fmt.Errorf("get S3 Alertmanager object: %w", err)
	}
	defer object.Body.Close()
	etag := aws.ToString(object.ETag)
	if err := checkETag(etag); err != nil {
		return nil, "", err
	}
	body, err := io.ReadAll(object.Body)
	return body, etag, err
}

func (b *S3) Put(ctx context.Context, key string, body []byte) error {
	_, err := b.put(ctx, key, body, nil, nil)
	return err
}

func (b *S3) PutIfMatch(ctx context.Context, key string, body []byte, match string) (string, error) {
	if match == "" {
		return b.put(ctx, key, body, nil, aws.String("*"))
	}
	if err := checkETag(match); err != nil {
		return "", err
	}
	return b.put(ctx, key, body, &match, nil)
}

func (b *S3) put(ctx context.Context, key string, body []byte, match, noneMatch *string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()
	if err := checkKey(ctx, key); err != nil {
		return "", err
	}
	object, err := b.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &b.bucket, Key: aws.String(b.prefix + key), Body: bytes.NewReader(body),
		IfMatch: match, IfNoneMatch: noneMatch,
	})
	if s3Status(err, http.StatusPreconditionFailed) || s3Status(err, http.StatusConflict) ||
		(match != nil && s3Status(err, http.StatusNotFound)) {
		return "", fmt.Errorf("%w: %w", ErrPreconditionFailed, err)
	}
	if err != nil {
		return "", fmt.Errorf("put S3 Alertmanager object: %w", err)
	}
	etag := aws.ToString(object.ETag)
	if match != nil || noneMatch != nil {
		if err := checkETag(etag); err != nil {
			return "", err
		}
	}
	return etag, nil
}

func (b *S3) Delete(ctx context.Context, key string) error {
	ctx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()
	if err := checkKey(ctx, key); err != nil {
		return err
	}
	_, err := b.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: &b.bucket, Key: aws.String(b.prefix + key),
	})
	return err
}

func s3Status(err error, status int) bool {
	var response *smithyhttp.ResponseError
	return errors.As(err, &response) && response.HTTPStatusCode() == status
}

func checkETag(tag string) error {
	if len(tag) < 3 || tag[0] != '"' || tag[len(tag)-1] != '"' {
		return errors.New("S3 Alertmanager object needs a single quoted ETag")
	}
	for i := 1; i < len(tag)-1; i++ {
		if c := tag[i]; c < 0x21 || c == '"' || c == 0x7f {
			return errors.New("invalid S3 Alertmanager ETag")
		}
	}
	return nil
}
