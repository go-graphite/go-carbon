package prompart

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const s3PublicationRoot = "prom-pub-v1/"

// The configured digest pins the manifest, which pins the descriptors and
// their data, index and optional frame table objects.
func s3ObjectKey(shard, kind string, digest v2part.Digest) string {
	return s3PublicationRoot + hex.EncodeToString([]byte(shard)) + "/" + kind + "/" + hex.EncodeToString(digest[:])
}

func (s *s3ReadSource) readManifest(ctx context.Context, shard string, pin v2part.Digest) (importedInventory, error) {
	b, err := s.readPinned(ctx, pin, s3ObjectKey(shard, "manifest", pin), pin, maxInventoryBytes)
	if err != nil {
		return importedInventory{}, err
	}
	m, err := parseInventory(b)
	if err != nil {
		return importedInventory{}, fmt.Errorf("%w: manifest for %q: %w", ErrS3Corrupt, shard, err)
	}
	return m, nil
}

func (s *s3ReadSource) readPinned(ctx context.Context, publication v2part.Digest, key string, digest v2part.Digest, limit int64) ([]byte, error) {
	return s.readPinnedSize(ctx, publication, key, digest, 0, limit)
}

func (s *s3ReadSource) readPinnedSize(ctx context.Context, publication v2part.Digest, key string, digest v2part.Digest, size, limit int64) ([]byte, error) {
	var b []byte
	err := s.readStartupObject(ctx, s.cache, publication, key, digest, size, limit, 0,
		func(src io.Reader, cached *s3CacheFile) ([]s3FrameRecordData, error) {
			raw, err := io.ReadAll(io.LimitReader(src, limit+1))
			if err != nil {
				return nil, err
			}
			if int64(len(raw)) > limit || size != 0 && int64(len(raw)) != size || cached == nil && sha256.Sum256(raw) != digest {
				return nil, fmt.Errorf("digest or length mismatch for %q", key)
			}
			b = raw
			return nil, nil
		})
	return b, err
}
