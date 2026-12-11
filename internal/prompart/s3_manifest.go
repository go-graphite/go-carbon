package prompart

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"

	"github.com/go-graphite/go-carbon/internal/v2part"
)

// A publication copies the canonical importer manifest without rewriting it.
// The configured digest pins the manifest, which pins the descriptors and
// their data and index objects. Keys follow the sealed publication namespace.
func s3ObjectKey(shard, kind string, digest v2part.Digest) string {
	return "prom-pub-v1/" + hex.EncodeToString([]byte(shard)) + "/" + kind + "/" + hex.EncodeToString(digest[:])
}

func (s *s3ReadSource) readManifest(ctx context.Context, shard string, pin v2part.Digest) (importedInventory, error) {
	b, err := s.readPinned(ctx, s3ObjectKey(shard, "manifest", pin), pin, maxInventoryBytes)
	if err != nil {
		return importedInventory{}, err
	}
	m, err := parseInventory(b)
	if err != nil {
		return importedInventory{}, fmt.Errorf("%w: manifest for %q: %w", ErrS3Corrupt, shard, err)
	}
	return m, nil
}

func (s *s3ReadSource) readPinned(ctx context.Context, key string, digest v2part.Digest, limit int64) (_ []byte, err error) {
	body, err := s.get(ctx, key, 0, 0, 0)
	if err != nil {
		return nil, err
	}
	defer func() { err = closeS3Body(body, err) }()
	b, err := io.ReadAll(io.LimitReader(body, limit+1))
	if err != nil {
		return nil, fmt.Errorf("%w: read %q: %w", ErrS3Corrupt, key, err)
	}
	if int64(len(b)) > limit || body.length != nil && int64(len(b)) != *body.length || sha256.Sum256(b) != digest {
		return nil, fmt.Errorf("%w: digest or length mismatch for %q", ErrS3Corrupt, key)
	}
	return b, nil
}
