package prompart

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/oklog/ulid/v2"
)

// UploadedBlocks is the local publication sink for one writable owner. Only
// directories renamed into the committed inventory are opened on recovery.
type UploadedBlocks struct {
	dir     string
	reader  *Reader
	indexed bool
	remote  *S3BlockPublisher
}

// OpenUploadedBlocks loads only committed backfills, including when the HTTP
// endpoint has subsequently been disabled.
func OpenUploadedBlocks(ctx context.Context, root string, reader *Reader, indexed bool) (*UploadedBlocks, error) {
	s := &UploadedBlocks{dir: filepath.Join(root, "prometheus", "backfill"), reader: reader, indexed: indexed}
	tenants, err := os.ReadDir(s.dir)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	for _, tenant := range tenants {
		path := filepath.Join(s.dir, tenant.Name())
		blocks, err := os.ReadDir(path)
		if err != nil {
			return nil, err
		}
		for _, entry := range blocks {
			if strings.HasPrefix(entry.Name(), ".pending-") {
				continue
			}
			block, err := s.open(ctx, filepath.Join(path, entry.Name()), tenant.Name(), entry.Name())
			if err != nil {
				return nil, fmt.Errorf("open committed upload %s: %w", entry.Name(), err)
			}
			reader.installUploadedBlock(block)
		}
	}
	return s, nil
}

func uploadTenantKey(tenant string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(tenant)))
}

// Published checks the same inventory that queries see.
func (s *UploadedBlocks) Published(tenant, id string) bool {
	s.reader.mu.RLock()
	defer s.reader.mu.RUnlock()
	for _, b := range s.reader.snapshotBlocks() {
		if b.uploaded && b.manifest.Tenant == tenant && b.manifest.Block == id {
			return true
		}
	}
	return false
}

// Publish verifies the source, prepares all parts in a private import root,
// and commits the verified inventory with one directory rename.
func (s *UploadedBlocks) Publish(ctx context.Context, tenant, source string) error {
	id := filepath.Base(source)
	if s.Published(tenant, id) {
		return nil
	}
	if err := verifyUploadSource(ctx, source, tenant); err != nil {
		return err
	}
	key := uploadTenantKey(tenant)
	parent := filepath.Join(s.dir, key)
	pending := filepath.Join(parent, ".pending-"+id)
	if err := os.MkdirAll(pending, 0700); err != nil {
		return err
	}
	for _, dir := range []string{filepath.Dir(s.dir), s.dir, parent} {
		if err := syncUploadedDirectory(dir); err != nil {
			return err
		}
	}
	report, err := ImportBatch(ctx, BatchImportOptions{
		Source: source, Tenant: tenant, Root: pending,
		BatchSeries: DefaultBatchSeries, PartBytes: DefaultPartBytes,
	})
	if err != nil {
		return fmt.Errorf("error validating block: %w", err)
	}
	b, err := s.open(ctx, report.Inventory, key, id)
	if err != nil {
		return err
	}
	if s.remote != nil {
		defer b.close()
		if err := s.remote.publishUpload(ctx, report.Inventory, b.manifest); err != nil {
			if errors.Is(err, ErrS3Corrupt) {
				return err
			}
			return fmt.Errorf("%w: %w", ErrUploadPublication, err)
		}
		ctx, cancel := context.WithTimeout(ctx, s.remote.limit)
		defer cancel()
		remoteKey := s.remote.uploadKey(tenant, id)
		pin, err := s.remote.source.readUploadSlot(ctx, remoteKey)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrUploadPublication, err)
		}
		remote, err := s.remote.source.openUploadPublication(ctx, remoteKey, pin, key, id)
		if err != nil {
			if errors.Is(err, ErrS3Corrupt) {
				return err
			}
			return fmt.Errorf("%w: %w", ErrUploadPublication, err)
		}
		s.reader.installUploadedBlock(remote)
		if err := os.RemoveAll(pending); err != nil {
			slog.Error("remove completed Prometheus import staging", "block", id, "error", err)
		}
		return nil
	}
	installed := false
	defer func() {
		if !installed {
			_ = b.close()
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Rename(report.Inventory, filepath.Join(parent, id)); err != nil {
		return err
	}
	// Once renamed, keep the finish in flight until the commit is durable
	// or shutdown takes over. Recovery opens the whole directory or reruns
	// the accepted finish if the rename did not reach disk.
	for delay := time.Second; ; delay = min(delay*2, 30*time.Second) {
		err := syncUploadedDirectory(parent)
		if err == nil {
			break
		}
		slog.Error("sync committed Prometheus upload", "block", id, "error", err)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	s.reader.installUploadedBlock(b)
	installed = true
	if err := os.RemoveAll(pending); err != nil {
		slog.Error("remove completed Prometheus import staging", "block", id, "error", err)
	}
	return nil
}

func (s *UploadedBlocks) open(ctx context.Context, dir, tenantKey, blockID string) (sealedBlock, error) {
	id, err := ulid.ParseStrict(blockID)
	if err != nil || id.String() != blockID {
		return sealedBlock{}, errors.New("invalid uploaded block ID")
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return sealedBlock{}, err
	}
	defer root.Close()
	m, err := readInventory(root)
	if err != nil {
		return sealedBlock{}, err
	}
	if m.Block != blockID || uploadTenantKey(m.Tenant) != tenantKey {
		return sealedBlock{}, errors.New("uploaded inventory identity does not match directory")
	}
	if err := validateInventoryFiles(root, m); err != nil {
		return sealedBlock{}, err
	}
	b, err := openSealedBlock(ctx, root, m, s.indexed, localIndexCache{})
	b.uploaded = true
	return b, err
}

func (r *Reader) installUploadedBlock(b sealedBlock) {
	r.lockInventory()
	defer r.unlockInventory()
	// The archive replaces recent intake seals after this prefix. Native
	// seals preserve the entire committed prefix when replacing the head.
	r.blocks = slices.Insert(r.blocks, r.floatArchived, b)
	r.floatArchived++
	r.floatSealed++
}

func syncUploadedDirectory(dir string) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	return errors.Join(syncDirectory(root), root.Close())
}

type uploadChunkError struct {
	message string
}

func (e uploadChunkError) Error() string { return e.message }

func verifyUploadSource(ctx context.Context, dir, tenant string) error {
	src, _, bounds, err := readSourceBlock(dir)
	if err != nil {
		return fmt.Errorf("error validating block: %w", err)
	}
	defer src.close()
	err = src.scan(ctx, tenant, bounds, func(series sourceSeries) error {
		for i, meta := range series.chunks {
			if err := ctx.Err(); err != nil {
				return err
			}
			if _, _, err := src.chunks.ChunkOrIterable(meta); err != nil {
				return uploadChunkError{fmt.Sprintf("verify chunk %d of series %d: failed to read chunk %d: %s", i, series.ref, meta.Ref, err)}
			}
		}
		return nil
	})
	var chunkErr uploadChunkError
	switch {
	case errors.As(err, &chunkErr):
		return fmt.Errorf("error validating block: %w", chunkErr)
	case err != nil:
		return fmt.Errorf("error validating block: %w", err)
	default:
		return nil
	}
}
