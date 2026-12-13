package alertstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
)

var _ ConditionalBucket = (*Filesystem)(nil)

func (b *Filesystem) GetVersion(ctx context.Context, key string) ([]byte, string, error) {
	data, err := b.Get(ctx, key)
	if err != nil {
		return nil, "", err
	}
	return data, filesystemETag(data), nil
}

func (b *Filesystem) PutIfMatch(ctx context.Context, key string, data []byte, match string) (string, error) {
	if !b.writable {
		return "", errors.New("Alertmanager bucket is read-only")
	}
	if err := checkKey(ctx, key); err != nil {
		return "", err
	}
	// Separate opens of the same bucket directory share a lock across
	// processes. Open without creating a bucket object visible to Mimir.
	dir, err := b.root.Open(".")
	if err != nil {
		return "", err
	}
	defer dir.Close()
	if err := lockBucket(ctx, dir); err != nil {
		return "", fmt.Errorf("lock Alertmanager filesystem bucket: %w", err)
	}
	// Closing dir releases the lock, including on an error before rename.
	_, tag, err := b.GetVersion(ctx, key)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return "", err
	}
	if tag != match {
		return "", ErrPreconditionFailed
	}
	if err := b.Put(ctx, key, data); err != nil {
		return "", err
	}
	return filesystemETag(data), nil
}

func filesystemETag(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
