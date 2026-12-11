package prompart

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"golang.org/x/sync/errgroup"
)

// Reader owns a fixed snapshot of verified local TSDB inventories. Imported
// part files must remain immutable while open. A new inventory requires a
// new Reader.
type Reader struct {
	mu     sync.RWMutex // Each request pins the snapshot until it finishes.
	blocks []sealedBlock
	caches *readCaches
}

type sealedBlock struct {
	manifest importedInventory
	parts    []sealedPart
}

type sealedPart struct {
	desc   partDescriptor
	runs   []run
	keys   []labels.Labels // Used by the scan when caches are disabled.
	index  partQueryIndex
	mapped *mappedIndex
	data   *os.File
	frames []int64 // Stored offset of each fixed-size raw data frame.
}

// ReaderOptions sets the memory budgets for the sealed reader's two LRUs.
// A zero budget disables that cache. Either positive budget enables the
// compact query index and source-window scan. MmapIndexDir enables checked
// images from an operator-managed directory.
type ReaderOptions struct {
	PostingsCacheBytes int64
	BlocksCacheBytes   int64
	MmapIndexDir       string
}

func (o ReaderOptions) Validate() error {
	if o.PostingsCacheBytes < 0 || o.BlocksCacheBytes < 0 {
		return errors.New("Prometheus read cache budgets must be non-negative")
	}
	if o.MmapIndexDir != "" && !filepath.IsAbs(o.MmapIndexDir) {
		return errors.New("Prometheus mmap index directory must be absolute")
	}
	return nil
}

// OpenReader accepts a committed block inventory directory or the import
// root passed to prom-blockimport. Every block and part must verify before
// the snapshot is published.
func OpenReader(ctx context.Context, dir string) (*Reader, error) {
	return OpenReaderWithOptions(ctx, dir, ReaderOptions{})
}

func OpenReaderWithOptions(ctx context.Context, dir string, options ReaderOptions) (_ *Reader, err error) {
	if err := options.Validate(); err != nil {
		return nil, err
	}
	indexed := options.PostingsCacheBytes > 0 || options.BlocksCacheBytes > 0
	var images *os.Root
	if options.MmapIndexDir != "" {
		var err error
		images, err = os.OpenRoot(options.MmapIndexDir)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("open mmap index directory: %w", err)
		}
		if images != nil {
			defer images.Close()
		}
	}
	reader := &Reader{blocks: make([]sealedBlock, 0)}
	if indexed {
		reader.caches = &readCaches{
			postings: byteCache[postingsKey, []rowRange]{budget: options.PostingsCacheBytes},
			blocks:   byteCache[blockKey, []byte]{budget: options.BlocksCacheBytes},
		}
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, reader.Close())
		}
	}()
	err = visitSealedInventories(ctx, dir, func(root *os.Root, m importedInventory) error {
		b, err := openSealedBlock(ctx, root, m, indexed, images)
		if err == nil {
			reader.blocks = append(reader.blocks, b)
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(reader.blocks, func(a, b sealedBlock) int {
		return cmp.Or(cmp.Compare(a.manifest.SourceBounds.MinTime, b.manifest.SourceBounds.MinTime),
			cmp.Compare(a.manifest.Block, b.manifest.Block))
	})
	return reader, nil
}

func visitSealedInventories(ctx context.Context, dir string, visit func(*os.Root, importedInventory) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	visitBlock := func(root *os.Root, id string) error {
		m, err := readInventory(root)
		if err != nil {
			return fmt.Errorf("read committed inventory: %w", err)
		}
		if id != "" && m.Block != id {
			return fmt.Errorf("inventory block does not match directory %q", id)
		}
		if err := validateInventoryFiles(root, m); err != nil {
			return err
		}
		return visit(root, m)
	}
	_, err = root.Lstat(manifestName)
	if err == nil {
		return visitBlock(root, "")
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	imported, err := root.OpenRoot(filepath.Join(intakeGroup, "imported"))
	if err != nil {
		return fmt.Errorf("open committed inventories: %w", err)
	}
	defer imported.Close()
	entries, err := fs.ReadDir(imported.FS(), ".")
	if err != nil {
		return err
	}
	if len(entries) == 0 {
		return errors.New("no committed Prometheus inventories")
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		id, err := ulid.ParseStrict(entry.Name())
		if !entry.IsDir() || err != nil || id.String() != entry.Name() {
			return fmt.Errorf("invalid imported block directory %q", entry.Name())
		}
		block, err := imported.OpenRoot(entry.Name())
		if err != nil {
			return err
		}
		err = errors.Join(visitBlock(block, entry.Name()), block.Close())
		if err != nil {
			return fmt.Errorf("open inventory %s: %w", entry.Name(), err)
		}
	}
	return nil
}

func openSealedBlock(ctx context.Context, root *os.Root, m importedInventory, indexed bool, images *os.Root) (_ sealedBlock, err error) {
	b := sealedBlock{manifest: m, parts: make([]sealedPart, len(m.Parts))}
	defer func() {
		if err != nil {
			err = errors.Join(err, b.close())
		}
	}()
	group, openCtx := errgroup.WithContext(ctx)
	group.SetLimit(min(4, runtime.GOMAXPROCS(0)))
	for i, entry := range m.Parts {
		group.Go(func() error {
			part, err := openSealedPart(openCtx, root, m, entry, indexed, images)
			if err != nil {
				return fmt.Errorf("open part %s: %w", entry.name(), err)
			}
			b.parts[i] = part
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return sealedBlock{}, err
	}
	if err := ctx.Err(); err != nil {
		return sealedBlock{}, err
	}
	var order sourceRowOrder
	builder := labels.NewScratchBuilder(16)
	for _, part := range b.parts {
		if part.rowCount() == 0 {
			continue
		}
		if order.seen && labels.Compare(order.previous, part.labelsAt(0, &builder)) >= 0 {
			return sealedBlock{}, errors.New("unordered source row keys across parts")
		}
		order.previous, order.seen = part.labelsAt(part.rowCount()-1, &builder), true
	}
	return b, nil
}

func openSealedPart(ctx context.Context, root *os.Root, m importedInventory, entry inventoryPart, indexed bool, images *os.Root) (out sealedPart, err error) {
	if err := ctx.Err(); err != nil {
		return sealedPart{}, err
	}
	digest, err := entry.digest()
	if err != nil {
		return sealedPart{}, err
	}
	part, err := root.OpenRoot(entry.name())
	if err != nil {
		return sealedPart{}, err
	}
	defer part.Close()
	p, err := openPart(part, digest)
	if err != nil {
		return sealedPart{}, err
	}
	var mapped *mappedIndex
	defer func() {
		err = errors.Join(err, p.index.close())
		if err != nil {
			err = errors.Join(err, p.data.close(), mapped.close())
			out = sealedPart{}
		} else {
			p.data.frames.dec.Close() // Transfer only the pinned data file.
		}
	}()
	if err := validateInventoryPart(root, m, entry, p.desc); err != nil {
		return sealedPart{}, err
	}
	if images != nil {
		// An absent, unsupported or invalid image leaves the decoded
		// index as the serving path.
		mapped, _ = openMappedIndex(ctx, images, digest, p.desc)
		if ctx.Err() != nil {
			return sealedPart{}, ctx.Err()
		}
	}
	if mapped != nil {
		// The derivative is optional. The canonical objects still have to
		// match the hashes covered by the pinned descriptor.
		if err := verifyCanonicalIndex(ctx, p.index); err != nil {
			return sealedPart{}, err
		}
		out = sealedPart{desc: p.desc, data: p.data.f, mapped: mapped, index: mapped}
	} else {
		out, err = decodeSealedRows(ctx, p, m, indexed)
		if err != nil {
			return sealedPart{}, err
		}
	}
	out.frames, err = verifyDataFrames(ctx, out.data, out.desc)
	if err != nil {
		return sealedPart{}, err
	}
	return out, ctx.Err()
}

func decodeSealedRows(ctx context.Context, p *partReader, m importedInventory, indexed bool) (sealedPart, error) {
	// Do not allocate based on the untrusted row count alone. Read from the
	// checked index, and grow only for rows that are actually present.
	out := sealedPart{desc: p.desc, data: p.data.f}
	var index queryIndexBuilder
	if indexed {
		index = newQueryIndexBuilder()
	}
	var order sourceRowOrder
	for range p.desc.SourceRows {
		if err := ctx.Err(); err != nil {
			return sealedPart{}, err
		}
		key, err := p.readSourceRowKey()
		if err != nil {
			return sealedPart{}, err
		}
		if order.seen && labels.Compare(order.previous, key) >= 0 {
			return sealedPart{}, errors.New("unordered source row keys")
		}
		order.previous, order.seen = key, true
		row, err := p.readRunIndex()
		if err != nil {
			return sealedPart{}, err
		}
		if row.MinMS < m.SourceBounds.MinTime || row.MaxMS >= m.SourceBounds.MaxTime {
			return sealedPart{}, errors.New("source row outside block bounds")
		}
		out.runs = append(out.runs, row)
		if indexed {
			if err := index.add(key); err != nil {
				return sealedPart{}, err
			}
		} else {
			out.keys = append(out.keys, key)
		}
	}
	if p.offset != p.rawBytes {
		return sealedPart{}, errors.New("sealed data length differs from sample runs")
	}
	if err := p.index.finish(); err != nil {
		return sealedPart{}, err
	}
	if indexed {
		built := index.index
		out.index = &built
	}
	return out, nil
}

func indexImageName(digest v2part.Digest) string {
	return fmt.Sprintf("%x.mmap", digest[:])
}

func (p *sealedPart) rowCount() int {
	if p.mapped != nil {
		return len(p.mapped.runs) / imageRunSize
	}
	return len(p.runs)
}

func (p *sealedPart) runAt(i int) run {
	if p.mapped != nil {
		return p.mapped.runAt(i)
	}
	return p.runs[i]
}

func (b sealedBlock) close() error {
	var err error
	for _, part := range b.parts {
		err = errors.Join(err, part.mapped.close())
		if part.data != nil {
			err = errors.Join(err, part.data.Close())
		}
	}
	return err
}

// Close waits for selects that pinned the snapshot, then releases the data
// files and mappings. Future selects fail with os.ErrClosed.
func (r *Reader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	var err error
	for _, block := range r.blocks {
		err = errors.Join(err, block.close())
	}
	r.blocks = nil
	r.caches = nil
	return err
}

func (r *Reader) pinSelect(ctx context.Context, req prom.SelectRequest) ([]sealedBlock, selectPlan, error) {
	plan, err := planSelect(ctx, req)
	if err != nil {
		return nil, selectPlan{}, err
	}
	r.mu.RLock()
	if r.blocks == nil {
		r.mu.RUnlock()
		return nil, selectPlan{}, os.ErrClosed
	}
	if r.caches != nil && r.caches.postings.budget > 0 {
		plan.postingsID = matcherKey(plan.matchers)
	}
	return r.blocks, plan, nil
}

func (r *Reader) Select(ctx context.Context, req prom.SelectRequest) ([]prom.SelectSeries, error) {
	return r.SelectWithLimits(ctx, req, prom.QueryLimits{})
}

// SelectWithLimits applies request-local tenant bounds before publishing any result.
func (r *Reader) SelectWithLimits(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits) ([]prom.SelectSeries, error) {
	blocks, plan, err := r.pinSelect(ctx, req)
	if err != nil {
		return nil, err
	}
	defer r.mu.RUnlock()

	accounting := queryAccounting{limits: limits}
	if req.LabelsOnly {
		// Series discovery accounts for matching series without reading samples.
		accounting.limits.MaxFetchedChunks = 0
		accounting.limits.MaxSamples = 0
	}
	var sets []storage.SeriesSet
	for _, b := range blocks {
		if !plan.matchesBlock(b) {
			continue
		}
		var rows []storage.Series
		for i := range b.parts {
			var err error
			rows, err = b.parts[i].selectRows(ctx, plan, r.caches, &accounting, rows)
			if err != nil {
				return nil, err
			}
		}
		// Batch ranges are disjoint and ordered within the source block. One
		// set per source block preserves G08's tie-breaking across blocks.
		sets = append(sets, &importedSeriesSet{remaining: rows})
	}
	var out []prom.SelectSeries
	if req.LabelsOnly {
		merged := storage.NewMergeSeriesSet(sets, 0, storage.ChainedSeriesMerge)
		for merged.Next() {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			out = append(out, prom.SelectSeries{Labels: merged.At().Labels()})
		}
		if err := errors.Join(ctx.Err(), merged.Err()); err != nil {
			return nil, err
		}
		return out, nil
	}
	err = visitImportedSeries(ctx, sets, func(ls labels.Labels, points []sample) error {
		samples := make([]prom.SelectSample, len(points))
		for i, p := range points {
			samples[i] = prom.SelectSample(p)
		}
		out = append(out, prom.SelectSeries{Labels: ls, Samples: samples})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
