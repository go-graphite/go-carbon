package rulestore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

const (
	s3PageSize  = 1000
	s3MaxPages  = 100
	s3OpTimeout = 15 * time.Second
)

// S3 stores rule objects at their existing Mimir keys.
type S3 struct {
	client     *s3.Client
	bucket     string
	prefix     string
	cache      *Filesystem
	cacheScope string
}

var _ Bucket = (*S3)(nil)

// OpenS3 uses the same optional alphanumeric storage prefix as Mimir. Use a
// private cache directory. It can be removed between runs without losing rules.
func OpenS3(client *s3.Client, bucket, prefix, cacheDir string) (*S3, error) {
	if client == nil || bucket == "" {
		return nil, errors.New("rule S3 store needs a client and bucket")
	}
	for _, char := range prefix {
		if !strings.ContainsRune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789", char) {
			return nil, errors.New("S3 storage prefix must contain only ASCII letters and digits")
		}
	}
	store := &S3{client: client, bucket: bucket}
	if prefix != "" {
		store.prefix = prefix + "/"
	}
	if cacheDir != "" {
		if err := os.MkdirAll(cacheDir, 0o700); err != nil {
			return nil, fmt.Errorf("create rule cache: %w", err)
		}
		cache, err := OpenFilesystem(cacheDir)
		if err != nil {
			return nil, fmt.Errorf("open rule cache: %w", err)
		}
		opts := client.Options()
		store.cache = cache
		store.cacheScope = opts.Region + "\x00" + aws.ToString(opts.BaseEndpoint) + "\x00" + bucket + "\x00"
	}
	return store, nil
}

func (b *S3) Close() error {
	if b.cache != nil {
		return b.cache.Close()
	}
	return nil
}

// List always consults S3. Exceeding the page budget fails the whole listing.
func (b *S3) List(ctx context.Context, prefix string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, s3OpTimeout)
	defer cancel()
	fullPrefix := b.prefix + prefix
	input := &s3.ListObjectsV2Input{
		Bucket: &b.bucket, Prefix: &fullPrefix, MaxKeys: aws.Int32(s3PageSize),
	}
	seen := make(map[string]struct{})
	var keys []string
	for range s3MaxPages {
		page, err := b.client.ListObjectsV2(ctx, input)
		if err != nil {
			return nil, fmt.Errorf("list S3 rule objects: %w", err)
		}
		if len(page.Contents) > s3PageSize {
			return nil, fmt.Errorf("S3 rule listing returned more than %d objects on a page", s3PageSize)
		}
		for _, object := range page.Contents {
			if suffix, ok := strings.CutPrefix(aws.ToString(object.Key), fullPrefix); ok {
				keys = append(keys, prefix+suffix)
			}
		}
		if !aws.ToBool(page.IsTruncated) {
			return keys, nil
		}
		token := aws.ToString(page.NextContinuationToken)
		if _, repeated := seen[token]; token == "" || repeated {
			return nil, errors.New("S3 rule listing returned an invalid continuation token")
		}
		seen[token] = struct{}{}
		input.ContinuationToken = &token
	}
	return nil, fmt.Errorf("S3 rule listing exceeds %d pages", s3MaxPages)
}

func (b *S3) Get(ctx context.Context, key string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, s3OpTimeout)
	defer cancel()
	input := &s3.GetObjectInput{Bucket: &b.bucket, Key: aws.String(b.prefix + key)}
	var name, etag string
	var cached []byte
	if b.cache != nil {
		name = b.cacheName(key)
		etag, cached = b.readCache(ctx, name)
		if etag != "" {
			input.IfNoneMatch = &etag
		}
	}

	object, err := b.client.GetObject(ctx, input)
	if err != nil {
		var response *smithyhttp.ResponseError
		if etag != "" && errors.As(err, &response) && response.HTTPStatusCode() == http.StatusNotModified {
			return cached, nil
		}
		var missing *types.NoSuchKey
		if errors.As(err, &missing) {
			if b.cache != nil {
				_ = b.cache.Delete(ctx, name)
			}
			return nil, fmt.Errorf("get S3 rule object: %w: %w", fs.ErrNotExist, err)
		}
		return nil, fmt.Errorf("get S3 rule object: %w", err)
	}
	defer object.Body.Close()
	body, err := io.ReadAll(object.Body)
	if err != nil {
		return nil, fmt.Errorf("read S3 rule object: %w", err)
	}
	if b.cache != nil {
		b.writeCache(ctx, name, aws.ToString(object.ETag), body)
	}
	return body, nil
}

func (b *S3) Put(ctx context.Context, key string, body []byte) error {
	ctx, cancel := context.WithTimeout(ctx, s3OpTimeout)
	defer cancel()
	_, err := b.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &b.bucket, Key: aws.String(b.prefix + key), Body: bytes.NewReader(body),
	})
	if err != nil {
		return fmt.Errorf("put S3 rule object: %w", err)
	}
	return nil
}

func (b *S3) Delete(ctx context.Context, key string) error {
	ctx, cancel := context.WithTimeout(ctx, s3OpTimeout)
	defer cancel()
	_, err := b.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: &b.bucket, Key: aws.String(b.prefix + key),
	})
	if err != nil {
		return fmt.Errorf("delete S3 rule object: %w", err)
	}
	if b.cache != nil {
		_ = b.cache.Delete(ctx, b.cacheName(key))
	}
	return nil
}

func (b *S3) cacheName(key string) string {
	sum := sha256.Sum256([]byte(b.cacheScope + b.prefix + key))
	hash := hex.EncodeToString(sum[:])
	return hash[:2] + "/" + hash[2:]
}

func (b *S3) readCache(ctx context.Context, name string) (string, []byte) {
	entry, err := b.cache.Get(ctx, name)
	if err != nil || len(entry) <= sha256.Size {
		return "", nil
	}
	payload := entry[sha256.Size:]
	checksum := sha256.Sum256(payload)
	if !bytes.Equal(checksum[:], entry[:sha256.Size]) {
		return "", nil
	}
	etag, body, ok := bytes.Cut(payload, []byte{'\n'})
	if !ok || !validETag(string(etag)) {
		return "", nil
	}
	return string(etag), body
}

func (b *S3) writeCache(ctx context.Context, name, etag string, body []byte) {
	if !validETag(etag) {
		_ = b.cache.Delete(ctx, name)
		return
	}
	// The checksum covers the ETag and bytes. Publish them together so
	// concurrent or interrupted writes cannot pair bytes with another ETag.
	entry := make([]byte, sha256.Size, sha256.Size+len(etag)+1+len(body))
	entry = append(entry, etag...)
	entry = append(entry, '\n')
	entry = append(entry, body...)
	checksum := sha256.Sum256(entry[sha256.Size:])
	copy(entry, checksum[:])
	_ = b.cache.Put(ctx, name, entry)
}

func validETag(etag string) bool {
	// If-None-Match accepts a wildcard or list. A cache entry may only
	// revalidate the single opaque entity tag returned with its object.
	if len(etag) < 2 || etag[0] != '"' || etag[len(etag)-1] != '"' {
		return false
	}
	for i := 1; i < len(etag)-1; i++ {
		if c := etag[i]; c < 0x21 || c == '"' || c == 0x7f {
			return false
		}
	}
	return true
}
