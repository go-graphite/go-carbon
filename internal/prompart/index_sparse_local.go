package prompart

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"sync/atomic"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const sparseIndexReceipt = sparseIndexName + indexReceiptSuffix

// A sparse directory is derived from the canonical index in a trusted
// preparation step. Require its verified receipt on this filesystem and
// hash the complete directory before trusting any of its offsets.
func openSparseDirectory(ctx context.Context, part *os.Root, p *partReader, digest v2part.Digest) (_ sparseDirectory, err error) {
	f, err := openIndexReceipt(part, sparseIndexName)
	if err != nil {
		return sparseDirectory{}, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()

	receipt, ok := readIndexReceipt(part, sparseIndexReceipt)
	if !ok || receipt.Version != indexReceiptVersion || receipt.Descriptor != digest ||
		receipt.Image.Size <= 0 || receipt.Image.Size > maxSparseIndexBytes {
		return sparseDirectory{}, errSparseIndex
	}
	if err := receipt.checkFiles(p.index.f, f); err != nil {
		return sparseDirectory{}, err
	}
	raw, err := io.ReadAll(io.LimitReader(indexContextReader{ctx, f}, receipt.Image.Size+1))
	if err != nil {
		return sparseDirectory{}, err
	}
	if int64(len(raw)) != receipt.Image.Size || sha256.Sum256(raw) != receipt.ImageSHA256 {
		return sparseDirectory{}, errSparseIndex
	}
	if err := receipt.checkFiles(p.index.f, f); err != nil {
		return sparseDirectory{}, err
	}
	return readSparseDirectory(raw, digest, p.desc)
}

func prepareImportSparseIndex(ctx context.Context, part *os.Root, digest v2part.Digest) (err error) {
	p, err := openPart(part, digest)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, p.close()) }()
	if dir, err := openSparseDirectory(ctx, part, p, digest); err == nil {
		// Check both edge rows when reusing an existing receipt.
		s := sparsePart{directory: dir, canonical: p.index.f, desc: p.desc}
		return s.readBoundaries(ctx)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	canonical, err := identifyIndexFile(p.index.f)
	if err != nil {
		return err
	}
	raw, err := buildSparseDirectory(ctx, part, digest, p.desc)
	if err != nil {
		return err
	}
	// The receipt is written last. An interrupted or concurrent preparation
	// can only leave a directory with no matching receipt.
	if err := writeInventoryFile(part, sparseIndexName, raw); err != nil {
		return err
	}
	f, err := openIndexReceipt(part, sparseIndexName)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	identity, err := identifyIndexFile(f)
	if err != nil {
		return err
	}
	sum, n, err := hashIndexBytes(ctx, io.LimitReader(f, int64(len(raw))+1))
	if err != nil {
		return err
	}
	if n != int64(len(raw)) || sum != sha256.Sum256(raw) {
		return errSparseIndex
	}
	receipt := indexReceipt{
		Version: indexReceiptVersion, Descriptor: digest, Canonical: canonical,
		Image: identity, ImageSHA256: sum,
	}
	if err := receipt.checkFiles(p.index.f, f); err != nil {
		return err
	}
	return writeIndexReceipt(part, sparseIndexReceipt, receipt)
}

// PrepareSparseIndexes builds receipt-backed directories next to the sealed
// parts of a writable, offline inventory. It leaves canonical files intact.
func PrepareSparseIndexes(ctx context.Context, inventory string) (int, error) {
	var prepared atomic.Int64
	err := visitSealedInventories(ctx, inventory, func(root *os.Root, m importedInventory) error {
		return openLocalParts(ctx, len(m.Parts), func(ctx context.Context, i int) error {
			entry := m.Parts[i]
			digest, err := entry.digest()
			if err != nil {
				return err
			}
			part, err := root.OpenRoot(entry.name())
			if err != nil {
				return err
			}
			err = errors.Join(prepareImportSparseIndex(ctx, part, digest), part.Close())
			if err != nil {
				return fmt.Errorf("prepare sparse index for %s: %w", entry.name(), err)
			}
			prepared.Add(1)
			return nil
		})
	})
	return int(prepared.Load()), err
}
