package prompart

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"sync/atomic"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// verifyMappedIndex checks an immutable image and the canonical index it
// represents. A matching receipt skips hashing and the structural scan.
// The opened descriptors, image header and file identities are still checked.
func verifyMappedIndex(ctx context.Context, images *os.Root, digest v2part.Digest, p *partReader, receipts ...*os.Root) (*mappedIndex, indexReceipt, bool, error) {
	return verifyMappedIndexForRead(ctx, images, digest, p, localIndexCache{}, receipts...)
}

func verifyMappedIndexForRead(ctx context.Context, images *os.Root, digest v2part.Digest, p *partReader, cache localIndexCache, receipts ...*os.Root) (_ *mappedIndex, receipt indexReceipt, hit bool, err error) {
	name := indexImageName(digest)
	file, raw, release, err := mapIndexFile(images, name)
	if err != nil {
		return nil, receipt, false, err
	}
	keepFile := false
	var mapped *mappedIndex
	defer func() {
		if !keepFile {
			err = errors.Join(err, file.Close())
		}
		if err != nil {
			if mapped != nil && mapped.releaseLabels != nil {
				err = errors.Join(err, mapped.releaseLabels())
			}
			err = errors.Join(err, release())
		}
	}()

	receipt = indexReceipt{Version: indexReceiptVersion, Descriptor: digest}
	receipt.Canonical, err = identifyIndexFile(p.index.f)
	if err != nil {
		return nil, receipt, false, err
	}
	receipt.Image, err = identifyIndexFile(file)
	if err != nil {
		return nil, receipt, false, err
	}
	if int64(len(raw)) != receipt.Image.Size {
		return nil, receipt, false, errIndexImage
	}
	sections, err := parseIndexSections(raw, digest)
	if err != nil {
		return nil, receipt, false, err
	}
	receipt.ImageSHA256 = v2part.Digest(raw[indexImageHeader-sha256.Size : indexImageHeader])
	magic := string(raw[:len(indexImageMagic)])
	mapped = indexFromSections(sections, magic)
	if magic == indexPackedImageMagic && !mapped.initPackedLayout(p.desc) {
		return nil, receipt, false, errIndexImage
	}
	for _, root := range receipts {
		if root == nil {
			continue
		}
		if saved, ok := readIndexReceipt(root, name+indexReceiptSuffix); ok && saved == receipt {
			hit = true
			break
		}
	}
	if !hit {
		if err := verifyCanonicalIndex(ctx, p.index); err != nil {
			return nil, receipt, false, err
		}
		if err := verifyImageHash(ctx, file, int64(len(raw)), receipt.ImageSHA256); err != nil {
			return nil, receipt, false, err
		}
		if err := mapped.validate(ctx, p.desc); err != nil {
			return nil, receipt, false, err
		}
	}
	if err := receipt.checkFiles(p.index.f, file); err != nil {
		return nil, receipt, false, err
	}
	if err := ctx.Err(); err != nil {
		return nil, receipt, false, err
	}
	if cache.residentLabels != nil {
		if err := cache.residentLabels.load(ctx, mapped, file, receipt.Image, sections); err != nil {
			return nil, receipt, false, err
		}
	}
	mapped.rowReader = newIndexRowReader(file, raw, cache.rowReadBytes)
	keepFile = mapped.rowReader != nil
	mapped.release = release
	releaseLabels := mapped.releaseLabels
	if !keepFile && releaseLabels == nil {
		return mapped, receipt, hit, nil
	}
	mapped.release = func() error {
		var err error
		if keepFile {
			err = file.Close()
		}
		if releaseLabels != nil {
			err = errors.Join(err, releaseLabels())
		}
		return errors.Join(err, release())
	}
	return mapped, receipt, hit, nil
}

// IndexVerificationReport counts verified images and verification receipts
// that matched the files on this filesystem.
type IndexVerificationReport struct {
	Parts       int `json:"parts"`
	ReceiptHits int `json:"receiptHits"`
}

// VerifyImportedIndexes checks prepared images in a committed inventory.
// Only the separate receipt directory is updated, so the inventory and
// images may be on read-only storage.
func VerifyImportedIndexes(ctx context.Context, inventory string, options ReaderOptions) (IndexVerificationReport, error) {
	if options.IndexReceiptDir == "" {
		return IndexVerificationReport{}, errors.New("index verification requires an absolute receipt directory")
	}
	if err := options.Validate(); err != nil {
		return IndexVerificationReport{}, err
	}
	if err := checkReceiptLocation(inventory, options.IndexReceiptDir); err != nil {
		return IndexVerificationReport{}, err
	}
	cache, err := openLocalIndexCache(options)
	if err != nil {
		return IndexVerificationReport{}, err
	}
	defer cache.close()
	var parts, hits atomic.Int64
	err = visitSealedInventories(ctx, inventory, func(root *os.Root, m importedInventory) error {
		return openLocalParts(ctx, len(m.Parts), func(ctx context.Context, i int) error {
			entry := m.Parts[i]
			hit, err := verifyImportedIndex(ctx, root, m, entry, cache)
			if err != nil {
				return fmt.Errorf("verify imported index %s: %w", entry.name(), err)
			}
			parts.Add(1)
			if hit {
				hits.Add(1)
			}
			return nil
		})
	})
	return IndexVerificationReport{Parts: int(parts.Load()), ReceiptHits: int(hits.Load())}, err
}

func verifyImportedIndex(ctx context.Context, root *os.Root, m importedInventory, entry inventoryPart, cache localIndexCache) (_ bool, err error) {
	digest, err := entry.digest()
	if err != nil {
		return false, err
	}
	part, err := root.OpenRoot(entry.name())
	if err != nil {
		return false, err
	}
	defer part.Close()
	p, err := openPart(part, digest)
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, p.close()) }()
	if err := validateInventoryPart(root, m, entry, p.desc); err != nil {
		return false, err
	}
	mapped, receipt, hit, err := cache.lookup(ctx, part, p, digest)
	if err != nil {
		return false, err
	}
	if err := mapped.close(); err != nil {
		return false, err
	}
	name := indexImageName(digest) + indexReceiptSuffix
	if old, ok := readIndexReceipt(cache.receipts, name); !ok || old != receipt {
		if err := writeIndexReceipt(cache.receipts, name, receipt); err != nil {
			return false, err
		}
	}
	return hit, nil
}
