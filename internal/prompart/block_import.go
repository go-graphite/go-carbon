package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"

	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/v2root"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/index"
	"golang.org/x/sync/errgroup"
)

const (
	DefaultBatchSeries = 1_048_576
	DefaultPartBytes   = 805_306_368

	maxBatchWorkers = 8
	checkpointName  = ".import.json"
)

// BatchImportOptions describes one immutable TSDB block and its destination.
type BatchImportOptions struct {
	Source, Tenant, Root string
	BatchSeries          int
	PartBytes            uint64
	PrepareIndexImages   bool             // Seal a mmap image and receipt alongside each part.
	SourceDataFormat     SourceDataFormat // Zero selects compact for new imports and preserves resumed layouts.
	BuildSparseIndex     bool             // Seal a sparse directory and receipt alongside each part.
}

// BatchImportReport describes the completed inventory. Part and sample counts
// include the sealed parts verified again and reused by this invocation.
type BatchImportReport struct {
	Block          string `json:"block"`
	Inventory      string `json:"inventory"`
	ManifestSHA256 string `json:"manifestSHA256"`
	Parts          int    `json:"parts"`
	ReusedParts    int    `json:"reusedParts"`
	SourceSeries   uint64 `json:"sourceSeries"`
	Series         uint64 `json:"series"`
	Samples        uint64 `json:"samples"`
	Stale          uint64 `json:"stale"`
	SourceChunks   uint64 `json:"sourceChunks"`
	PartBytes      uint64 `json:"partBytes"`
}

// ImportBatch publishes a complete inventory after every part has passed
// readback against the immutable source. A retry verifies and reuses sealed
// parts with the same source and layout.
func ImportBatch(ctx context.Context, o BatchImportOptions) (report BatchImportReport, err error) {
	if err := validateSourceTenant(o.Tenant); err != nil {
		return report, err
	}
	if o.BatchSeries <= 0 || o.PartBytes == 0 {
		return report, errors.New("batch series and part bytes must be positive")
	}
	if err := ctx.Err(); err != nil {
		return report, err
	}
	version, err := o.SourceDataFormat.partVersion()
	if err != nil {
		return report, err
	}
	srcPath, err := filepath.Abs(o.Source)
	if err != nil {
		return report, err
	}
	raw, err := os.ReadFile(filepath.Join(srcPath, "meta.json"))
	if err != nil {
		return report, fmt.Errorf("read meta.json: %w", err)
	}
	id, bounds, err := decodeSourceMeta(srcPath, raw)
	if err != nil {
		return report, fmt.Errorf("read meta.json: %w", err)
	}

	lock, err := v2root.AcquireForImport(o.Root)
	if err != nil {
		return report, err
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	src, err := openSource(srcPath, true)
	if err != nil {
		return report, err
	}
	defer src.close()

	spec := importSpec{
		Version: 1, Tenant: o.Tenant, Block: id.String(), SourceBounds: sourceBounds{bounds.min, bounds.max},
		SourceMetaSHA256: sha256.Sum256(raw), BatchSeries: uint64(o.BatchSeries), PartBytes: o.PartBytes,
		CompactSourceData: version == compactSourceVersion,
	}
	dir := filepath.Join(ImportedRoot(o.Root), spec.Block)
	root, err := openImportDir(o.Root, spec.Block)
	if err != nil {
		return report, err
	}
	defer root.Close()

	saved, err := readInventory(root)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return report, err
	}
	complete := err == nil
	preserveFormat := o.SourceDataFormat == SourceDataDefault
	if complete {
		if preserveFormat {
			spec.CompactSourceData = saved.CompactSourceData
		}
		if saved.importSpec != spec {
			return report, errors.New("completed inventory uses a different source or layout")
		}
	}
	parts, err := resumeImport(root, &spec, complete, preserveFormat)
	if err != nil {
		return report, err
	}
	desc := sourceDescriptor(o.Tenant, id, bounds, spec.partVersion())
	result, err := importBatches(ctx, root, src, desc, spec, parts, complete, importIndexes{image: o.PrepareIndexImages, sparse: o.BuildSparseIndex})
	if err != nil {
		return report, err
	}
	if err := ctx.Err(); err != nil {
		return report, err
	}
	data, err := json.Marshal(result.manifest)
	if err != nil {
		return report, err
	}
	if len(data) > maxInventoryBytes {
		return report, errors.New("imported inventory exceeds size limit")
	}
	if complete {
		old, err := json.Marshal(saved)
		if err != nil {
			return report, err
		}
		if !bytes.Equal(old, data) {
			return report, errors.New("completed inventory differs from verified parts")
		}
	} else if err := writeInventoryFile(root, manifestName, data); err != nil {
		return report, fmt.Errorf("publish inventory: %w", err)
	}
	if err := syncDirectory(root); err != nil {
		return report, err
	}
	digest := sha256.Sum256(data)
	report = BatchImportReport{
		Block: spec.Block, Inventory: dir, ManifestSHA256: hex.EncodeToString(digest[:]),
		Parts: len(result.manifest.Parts), ReusedParts: result.reused, SourceSeries: result.manifest.SourceSeries,
	}
	for _, p := range result.manifest.Parts {
		report.Series += p.Series
		report.Samples += p.Samples
		report.Stale += p.Stale
		report.SourceChunks += p.SourceChunks
		report.PartBytes += p.Bytes
	}
	return report, nil
}

// ImportedRoot contains one directory per source block, as used by the
// writable-daemon guard. A block directory is readable once block.json exists.
func ImportedRoot(root string) string { return filepath.Join(root, "prometheus", "imported") }

func openImportDir(path, block string) (*os.Root, error) {
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	// Sync each parent so publication survives a crash even for a new tree.
	dir := filepath.Join("prometheus", "imported", block)
	if err := root.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	for _, name := range []string{".", "prometheus", filepath.Join("prometheus", "imported")} {
		f, err := root.Open(name)
		if err != nil {
			return nil, err
		}
		if err := errors.Join(filesync.File(f), f.Close()); err != nil {
			return nil, err
		}
	}
	return root.OpenRoot(dir)
}

type importBatchResult struct {
	manifest importedInventory
	reused   int
}

func importBatches(parent context.Context, root *os.Root, src sourceBlock, desc partDescriptor, spec importSpec, saved map[uint64]inventorySpan, complete bool, indexes importIndexes) (importBatchResult, error) {
	name, val := index.AllPostingsKey()
	postings, err := src.index.Postings(parent, name, val)
	if err != nil {
		return importBatchResult{}, err
	}

	// Index validation touches large auxiliary tables that the import will
	// not scan again. Drop their mapped pages before the first batch.
	dropSourceIndexPages(src.indexFile.Bytes())

	workers, ctx := errgroup.WithContext(parent)
	workers.SetLimit(min(maxBatchWorkers, runtime.GOMAXPROCS(0)))
	// Each worker owns a contiguous batch. Results are collected in dispatch
	// order so scheduling and interruption cannot affect the inventory bytes.
	type result struct {
		parts  []inventoryPart
		reused int
	}
	var batches []*result
	var refs []storage.SeriesRef
	var total uint64
	dispatch := func(refs []storage.SeriesRef) {
		first := total - uint64(len(refs))
		out := new(result)
		batches = append(batches, out)
		workers.Go(func() error {
			var err error
			out.parts, out.reused, err = importBatchParts(ctx, root, src, desc, refs, first, spec.PartBytes, saved, complete, indexes)
			return err
		})
	}
	for ctx.Err() == nil && postings.Next() {
		refs = append(refs, postings.At())
		total++
		if uint64(len(refs)) == spec.BatchSeries {
			dispatch(refs)
			refs = nil
		}
	}
	if len(refs) != 0 && ctx.Err() == nil && postings.Err() == nil {
		dispatch(refs)
	}
	if err := errors.Join(workers.Wait(), postings.Err(), parent.Err()); err != nil {
		return importBatchResult{}, err
	}
	out := importBatchResult{manifest: importedInventory{importSpec: spec, SourceSeries: total, Parts: []inventoryPart{}}}
	for _, batch := range batches {
		out.manifest.Parts = append(out.manifest.Parts, batch.parts...)
		out.reused += batch.reused
	}
	if out.reused != len(saved) {
		return importBatchResult{}, errors.New("sealed checkpoint contains parts outside the source batches")
	}
	return out, nil
}

func importBatchParts(ctx context.Context, root *os.Root, src sourceBlock, desc partDescriptor, refs []storage.SeriesRef, first, limit uint64, saved map[uint64]inventorySpan, complete bool, indexes importIndexes) ([]inventoryPart, int, error) {
	var parts []inventoryPart
	var reused int
	for len(refs) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		span, found := saved[first]
		var report ImportReport
		var err error
		switch {
		case found:
			if span.End-first > uint64(len(refs)) {
				return nil, 0, errors.New("sealed checkpoint crosses a source batch boundary")
			}
			src.refs = refs[:int(span.End-first)]
			report, err = reuseImportedPart(ctx, root, src, desc, span, limit, indexes)
			reused++
		case complete:
			return nil, 0, errors.New("completed inventory is missing a source range")
		default:
			src.refs = refs
			span.First = first
			report, err = stagePart(ctx, root, desc, src, limit, indexes, func(n int) string {
				span.End = first + uint64(n)
				return span.name()
			})
		}
		if err != nil {
			return nil, 0, fmt.Errorf("import source range starting at %d: %w", first, err)
		}
		parts = append(parts, inventoryPart{
			inventorySpan: span, Descriptor: report.Descriptor,
			Series: report.Series, Samples: report.Samples, Stale: report.Stale,
			SourceChunks: report.SourceChunks, Bytes: report.PartBytes,
		})
		refs = refs[int(span.End-first):]
		first = span.End
	}
	return parts, reused, nil
}

type importIndexes struct {
	image, sparse bool
}

func (i importIndexes) prepare(ctx context.Context, part *os.Root, digest v2part.Digest) error {
	if i.image {
		if err := prepareImportIndex(ctx, part, digest); err != nil {
			return fmt.Errorf("prepare imported index: %w", err)
		}
	}
	if i.sparse {
		if err := prepareImportSparseIndex(ctx, part, digest); err != nil {
			return fmt.Errorf("prepare imported sparse index: %w", err)
		}
	}
	return nil
}

// prepareImportIndex reuses verified derivatives after a checkpoint or copy.
// A missing or invalid derivative is rebuilt from the checked sealed files.
func prepareImportIndex(ctx context.Context, part *os.Root, digest v2part.Digest) (err error) {
	p, err := openPart(part, digest)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, p.close()) }()

	mapped, receipt, hit, err := verifyMappedIndex(ctx, part, digest, p, part)
	if err != nil {
		var pending sealedPart
		pending, err = decodeSealedRows(ctx, p, p.data.f, true)
		if err != nil {
			return err
		}
		if err := pending.verifyDataFrames(ctx); err != nil {
			return err
		}
		if err := buildPartIndexImage(ctx, part, digest, &pending); err != nil {
			return err
		}
		mapped, receipt, hit, err = verifyMappedIndex(ctx, part, digest, p)
		if err != nil {
			return err
		}
	}
	if err := mapped.close(); err != nil {
		return err
	}
	if hit {
		return nil
	}
	return writeIndexReceipt(part, indexImageName(digest)+indexReceiptSuffix, receipt)
}
