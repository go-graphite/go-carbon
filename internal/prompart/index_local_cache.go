package prompart

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

type localIndexCache struct {
	images, receipts *os.Root
	useImported      bool
	sparseCutoff     time.Time
	sparseFrames     *byteCache[blockKey, []byte]
	sparsePostings   *byteCache[postingsKey, postingsResult]
	rowReadBytes     int
	residentLabels   *labelResidency
}

func openLocalIndexCache(options ReaderOptions) (localIndexCache, error) {
	cache := localIndexCache{useImported: options.UseImportedIndexes, rowReadBytes: options.RowReadBytes}
	if options.LabelResidentBytes > 0 {
		cache.residentLabels = &labelResidency{budget: options.LabelResidentBytes}
	}
	if options.MmapIndexDir != "" {
		images, err := os.OpenRoot(options.MmapIndexDir)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return localIndexCache{}, fmt.Errorf("open mmap index directory: %w", err)
		}
		cache.images = images
	}
	if options.IndexReceiptDir != "" {
		receipts, err := os.OpenRoot(options.IndexReceiptDir)
		if err != nil {
			cache.close()
			return localIndexCache{}, fmt.Errorf("open index receipt directory: %w", err)
		}
		cache.receipts = receipts
	}
	return cache, nil
}

func (c localIndexCache) close() {
	if c.images != nil {
		_ = c.images.Close()
	}
	if c.receipts != nil {
		_ = c.receipts.Close()
	}
}

func (c localIndexCache) locations(part *os.Root) [2]*os.Root {
	if c.useImported {
		return [2]*os.Root{part, c.images}
	}
	return [2]*os.Root{c.images}
}

func (c localIndexCache) lookup(ctx context.Context, part *os.Root, p *partReader, digest v2part.Digest) (*mappedIndex, indexReceipt, bool, error) {
	var failures error
	for _, images := range c.locations(part) {
		if images == nil {
			continue
		}
		var bundled *os.Root
		if images == part {
			bundled = part
		}
		mapped, receipt, hit, err := verifyMappedIndexForRead(ctx, images, digest, p, c, c.receipts, bundled)
		if err == nil {
			return mapped, receipt, hit, nil
		}
		if ctx.Err() != nil {
			return nil, indexReceipt{}, false, ctx.Err()
		}
		failures = errors.Join(failures, err)
	}
	if failures == nil {
		failures = os.ErrNotExist
	}
	return nil, indexReceipt{}, false, failures
}

// The verifier writes only outside the sealed inventory. Compare resolved
// paths so an alias of the inventory cannot become a receipt directory.
func checkReceiptLocation(inventory, receipts string) error {
	base, err := filepath.Abs(inventory)
	if err != nil {
		return err
	}
	base, err = filepath.EvalSymlinks(base)
	if err != nil {
		return err
	}
	dir, err := filepath.EvalSymlinks(receipts)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(base, dir)
	if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return errors.New("index receipt directory must be outside the inventory")
	}
	return err
}
