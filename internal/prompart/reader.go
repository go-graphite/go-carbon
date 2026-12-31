package prompart

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	"github.com/go-graphite/go-carbon/internal/v2root"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

// Reader owns a snapshot of verified Prometheus parts. Sealed part files
// remain immutable while open. An S3 reader configured for discovery can
// add publications between requests.
type Reader struct {
	mu                     sync.RWMutex // Pins the inventory and its resources until each request finishes.
	blocksMu               sync.Mutex   // Protects the slice header and serializes appends.
	blocks                 []sealedBlock
	floatSealed            int              // Prefix of committed blocks in a writable reader.
	floatArchived          int              // Archived and uploaded prefix of the committed blocks.
	floatSealEnds          map[string]int64 // Per-tenant exclusive high watermark across committed seals.
	floatOwner             bool
	trackSealAccess        bool
	activePostings         byteCache[activePostingsKey, *activePostings]
	activeRetireVersion    uint64
	caches                 *readCaches
	indexCache             localIndexCache
	workers                selectWorkers
	fastRows               bool
	s3Cache                *s3Cache
	s3QueryWorkers         int
	s3StartupBytesHashed   uint64
	versions               cacheVersions
	stopPublicationRefresh func()
	catalogLease           *catalogReadLease // Protected by mu with the inventory.
	catalogCoverageErr     error
}

type sealedBlock struct {
	sealAccess     *atomic.Int64
	uploaded       bool     // Independent of the native journal and seal sequence.
	archiveLease   *os.File // Pins local sparse fallbacks through a detach.
	manifest       importedInventory
	manifestPin    v2part.Digest // Nonzero for an inventory verified from S3.
	native         bool          // Written by the native owner.
	archiveBlock   *archiveBlockRef
	labelStart     *int64 // Discovery lower bound for a native source block.
	publicationKey string
	parts          []sealedPart
}

type sealedPart struct {
	desc         partDescriptor
	runs         []run
	live         [][]points.Point         // Present only for an unsealed intake part.
	liveTyped    []sourceRun              // Allocated only for a head with typed samples.
	late         map[int]prom.LateSamples // Out-of-order arrivals by row ordinal.
	membership   *ownerMembershipIndex    // Optional logical bounds for writable parts.
	keys         []labels.Labels          // Used by the scan when caches are disabled.
	index        partQueryIndex
	mapped       *mappedIndex
	sparse       *sparsePart
	floatLazy    *lazyFloatPart
	floatIndex   *floatIndexMapping
	data         *os.File
	s3Data       *s3PartData
	headReduced  bool            // Archive head discarded scalar timestamp conflicts.
	matched      bool            // Sparse rows already passed the complete matcher set.
	frames       []int64         // Stored offset of each fixed-size raw data frame.
	frameDigests []v2part.Digest // Authenticated compressed payloads for compact local parts.

	headLabelCount uint64 // Total across live head keys. Zero when it was not recorded.
}

// ReaderOptions sets the memory budgets for the sealed reader's two caches.
// A zero budget disables that cache. Either positive budget enables the
// compact query index and source-window scan. MmapIndexDir enables checked
// images from an operator-managed directory. UseImportedIndexes also enables
// images beside each sealed part. IndexReceiptDir caches verification for
// either kind of image in an operator-managed directory.
type ReaderOptions struct {
	PostingsCacheBytes int64
	BlocksCacheBytes   int64
	CacheShards        int // 0 or 1 keeps a single LRU per local cache.
	MmapIndexDir       string
	UseImportedIndexes bool
	IndexReceiptDir    string
	SparseIndexMinAge  time.Duration // Zero disables sparse reads.
	SelectWorkers      int           // Maximum lanes per Select, including its caller.
	RowReadBytes       int           // Maximum mmap record bytes inspected per part for cold reads.
	LabelResidentBytes int64         // Maximum resident symbol and decoded label bytes.
}

func (o ReaderOptions) Validate() error {
	if o.CacheShards < 0 || o.CacheShards > maxLocalReadCacheShards {
		return fmt.Errorf("v2.prom-cache-shards must be between 0 and %d, got %d", maxLocalReadCacheShards, o.CacheShards)
	}
	if o.SelectWorkers < 0 || o.RowReadBytes < 0 || o.LabelResidentBytes < 0 {
		return errors.New("Prometheus read and worker budgets must be non-negative")
	}
	if o.SparseIndexMinAge < 0 {
		return errors.New("Prometheus sparse index minimum age must be non-negative")
	}
	if o.PostingsCacheBytes < 0 || o.BlocksCacheBytes < 0 {
		return errors.New("Prometheus read cache budgets must be non-negative")
	}
	if o.MmapIndexDir != "" && !filepath.IsAbs(o.MmapIndexDir) {
		return errors.New("Prometheus mmap index directory must be absolute")
	}
	if o.IndexReceiptDir != "" {
		if !filepath.IsAbs(o.IndexReceiptDir) {
			return errors.New("Prometheus index receipt directory must be absolute")
		}
		if o.MmapIndexDir == "" && !o.UseImportedIndexes {
			return errors.New("Prometheus index receipt directory requires mmap images")
		}
	}
	return nil
}

func newReader(options ReaderOptions) *Reader {
	reader := &Reader{
		blocks:   make([]sealedBlock, 0),
		fastRows: options.RowReadBytes > 0 || options.LabelResidentBytes > 0,
	}
	reader.workers.max = options.SelectWorkers
	if options.PostingsCacheBytes > 0 || options.BlocksCacheBytes > 0 {
		reader.caches = &readCaches{
			postings: byteCache[postingsKey, postingsResult]{budget: options.PostingsCacheBytes},
			blocks: decodedFrameCache{
				byteCache: byteCache[blockKey, []byte]{budget: options.BlocksCacheBytes},
			},
		}
	}
	return reader
}

func (r *Reader) sortBlocks() {
	slices.SortFunc(r.blocks, func(a, b sealedBlock) int {
		return cmp.Or(cmp.Compare(a.manifest.SourceBounds.MinTime, b.manifest.SourceBounds.MinTime),
			cmp.Compare(a.manifest.Block, b.manifest.Block))
	})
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
	cache, err := openLocalIndexCache(options)
	if err != nil {
		return nil, err
	}
	reader := newReader(options)
	if reader.caches != nil {
		// Keep one quarter available for first reads and protect reused frames.
		reader.caches.blocks.protectedBudget = options.BlocksCacheBytes / 4 * 3
	}
	if options.CacheShards >= 2 && reader.caches != nil {
		reader.caches.shardLocal(options.CacheShards)
	}
	if options.PostingsCacheBytes > 0 {
		reader.caches.matchers.budget = options.MatcherCacheBytes()
	}
	if options.SparseIndexMinAge > 0 {
		cache.sparseCutoff = time.Now().Add(-options.SparseIndexMinAge)
		cache.sparseFrames = &byteCache[blockKey, []byte]{budget: SparseFrameCacheBytes}
		reader.indexCache = cache
	} else {
		defer cache.close()
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, reader.Close())
		}
	}()
	err = visitSealedInventories(ctx, dir, func(root *os.Root, m importedInventory) error {
		lease, err := v2root.ArchiveLease(root, false)
		if err != nil {
			return err
		}
		b, err := openSealedBlock(ctx, root, m, reader.caches != nil, cache)
		if err != nil {
			return errors.Join(err, lease.Close())
		}
		b.archiveLease = lease
		reader.blocks = append(reader.blocks, b)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if reader.blocks == nil {
		reader.blocks = []sealedBlock{} // A retired import root can be empty and open.
	}
	reader.sortBlocks()
	reader.versions.enabled = true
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
	publication, err := v2root.ArchiveLease(imported, false)
	if err != nil {
		return err
	}
	defer publication.Close()
	entries, err := fs.ReadDir(imported.FS(), ".")
	if err != nil {
		return err
	}
	if len(entries) == 0 {
		if info, err := root.Lstat(v2root.RetirementDirectory); err == nil && info.IsDir() {
			return nil
		}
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

func openSealedPart(ctx context.Context, root *os.Root, m importedInventory, entry inventoryPart, indexed bool, cache localIndexCache) (out sealedPart, err error) {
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
	keepPart := false
	defer func() {
		if !keepPart {
			_ = part.Close()
		}
	}()
	p, err := openPart(part, digest)
	if err != nil {
		return sealedPart{}, err
	}
	defer func() {
		if keepPart {
			p.index.frames.dec.Close()
		} else {
			err = errors.Join(err, p.index.close())
		}
		if err != nil {
			err = errors.Join(err, p.data.close(), out.mapped.close())
			out = sealedPart{}
		} else {
			p.data.frames.dec.Close() // Transfer only the pinned data file.
		}
	}()
	if err := validateInventoryPart(root, m, entry, p.desc); err != nil {
		return sealedPart{}, err
	}
	if !cache.sparseCutoff.IsZero() && p.desc.MaxMS < cache.sparseCutoff.UnixMilli() {
		if dir, dirErr := openSparseDirectory(ctx, part, p, digest); dirErr == nil {
			sparse := &sparsePart{
				directory: dir, part: part, canonical: p.index.f, desc: p.desc,
				digest: digest, cache: cache, indexed: indexed, openGate: make(chan struct{}, 1),
			}
			if err := sparse.readBoundaries(ctx); err != nil {
				return sealedPart{}, err
			}
			out = sealedPart{desc: p.desc, data: p.data.f, sparse: sparse}
		}
	}
	if out.sparse == nil {
		out, err = openFullIndex(ctx, part, p, digest, indexed, cache)
		if err != nil {
			return out, err
		}
	}
	if err := out.verifyDataFrames(ctx); err != nil {
		return out, err
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	keepPart = out.sparse != nil
	return out, nil
}

func openFullIndex(ctx context.Context, part *os.Root, p *partReader, digest v2part.Digest, indexed bool, cache localIndexCache) (sealedPart, error) {
	if err := ctx.Err(); err != nil {
		return sealedPart{}, err
	}
	// Missing or invalid derivatives leave the canonical decoded path.
	mapped, _, _, _ := cache.lookup(ctx, part, p, digest)
	if mapped != nil {
		return sealedPart{desc: p.desc, data: p.data.f, mapped: mapped, index: mapped}, nil
	}
	return decodeSealedRows(ctx, p, p.data.f, indexed)
}

func decodeSealedRows(ctx context.Context, p *partReader, data *os.File, indexed bool) (sealedPart, error) {
	// Do not allocate based on the untrusted row count alone. Read from the
	// checked index, and grow only for rows that are actually present.
	out := sealedPart{desc: p.desc, data: data}
	var index queryIndexBuilder
	if indexed {
		index = newQueryIndexBuilder()
	}
	var order sourceRowOrder
	var scratch sourceRowKeyScratch
	for range p.desc.SourceRows {
		if err := ctx.Err(); err != nil {
			return sealedPart{}, err
		}
		if indexed {
			if err := scratch.readBuffered(p.index.Reader); err != nil {
				return sealedPart{}, err
			}
			if err := index.addSourceRow(&scratch); err != nil {
				return sealedPart{}, err
			}
		} else {
			key, err := p.readSourceRowKey()
			if err != nil {
				return sealedPart{}, err
			}
			if order.seen && labels.Compare(order.previous, key) >= 0 {
				return sealedPart{}, errors.New("unordered source row keys")
			}
			order.previous, order.seen = key, true
			out.keys = append(out.keys, key)
		}
		row, err := p.readRunIndex()
		if err != nil {
			return sealedPart{}, err
		}
		if row.MinMS < p.desc.SourceBounds.MinTime || row.MaxMS >= p.desc.SourceBounds.MaxTime {
			return sealedPart{}, errors.New("source row outside block bounds")
		}
		out.runs = append(out.runs, row)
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
		return p.mapped.rowCount()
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
		if part.sparse != nil {
			err = errors.Join(err, part.sparse.close())
		}
		if part.floatLazy != nil && part.floatLazy.opened != nil {
			open := part.floatLazy.opened
			if open.data != nil {
				err = errors.Join(err, open.data.Close())
			}
			err = errors.Join(err, open.floatIndex.close())
		}
		err = errors.Join(err, part.floatIndex.close())
		if part.data != nil {
			err = errors.Join(err, part.data.Close())
		}
	}
	if b.archiveLease != nil {
		err = errors.Join(err, b.archiveLease.Close())
	}
	return err
}

// snapshotBlocks requires an inventory pin. Appends may extend the backing
// array, but cannot change the captured prefix while the caller holds mu.
func (r *Reader) snapshotBlocks() []sealedBlock {
	r.blocksMu.Lock()
	blocks := r.blocks[:len(r.blocks):len(r.blocks)]
	r.blocksMu.Unlock()
	return blocks
}

// Take the pin lock first so that a waiting inventory change does not
// block head publication while current queries finish.
func (r *Reader) lockInventory() {
	r.mu.Lock()
	r.blocksMu.Lock()
}

func (r *Reader) unlockInventory() {
	r.blocksMu.Unlock()
	r.mu.Unlock()
}

// Close waits for selects that pinned the snapshot, then releases the data
// files and mappings. Future selects fail with os.ErrClosed.
func (r *Reader) Close() error {
	return r.close(false)
}

func (r *Reader) close(discardS3Startup bool) error {
	if r.stopPublicationRefresh != nil {
		r.stopPublicationRefresh()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.blocksMu.Lock()
	blocks := r.blocks
	r.blocks = nil
	r.blocksMu.Unlock()
	r.activePostings.removeMatching(func(activePostingsKey) bool { return true })
	var err error
	for _, block := range blocks {
		err = errors.Join(err, block.close())
	}
	r.caches = nil
	r.indexCache.close()
	r.indexCache = localIndexCache{}
	if r.s3Cache != nil {
		err = errors.Join(err, r.s3Cache.close(discardS3Startup))
		r.s3Cache = nil
	}
	return err
}

func (r *Reader) pinSelect(ctx context.Context, req prom.SelectRequest) ([]sealedBlock, selectPlan, error) {
	if err := ctx.Err(); err != nil {
		return nil, selectPlan{}, err
	}
	r.mu.RLock()
	if r.catalogCoverageErr != nil || r.catalogLease != nil && r.catalogLease.remaining() <= 0 {
		err := r.catalogCoverageErr
		if err == nil {
			err = ErrS3CatalogCoverage
		}
		r.mu.RUnlock()
		return nil, selectPlan{}, err
	}
	var matchers *matcherCache
	if r.caches != nil {
		matchers = &r.caches.matchers
	}
	plan, err := planSelect(ctx, req, matchers)
	if err != nil {
		r.mu.RUnlock()
		return nil, selectPlan{}, err
	}
	blocks := r.snapshotBlocks()
	if blocks == nil {
		r.mu.RUnlock()
		return nil, selectPlan{}, os.ErrClosed
	}
	if r.trackSealAccess {
		now := time.Now().UnixNano()
		for _, block := range blocks {
			if block.sealAccess != nil && plan.matchesBlock(block) {
				for previous := block.sealAccess.Load(); previous < now && !block.sealAccess.CompareAndSwap(previous, now); previous = block.sealAccess.Load() {
				}
			}
		}
	}
	if r.caches != nil && r.caches.postings.budget > 0 {
		plan.postingsID = matcherKey(plan.matchers)
	}
	if !plan.labelsOnly && r.caches != nil && r.caches.blocks.protectedBudget > 0 {
		// Leave room for smaller selects when a scan fills probation.
		// One Select can replace one eighth of the probationary budget.
		plan.frameAdmission = &frameAdmission{}
		plan.frameAdmission.remaining.Store(max(dataBlockSize+cacheEntryOverhead, r.caches.blocks.budget/32))
	}
	plan.catalogLease = r.catalogLease
	plan.fastRows = r.fastRows
	if r.s3QueryWorkers > 1 {
		plan.s3Reads = make(s3QueryBudget, r.s3QueryWorkers)
	}
	return blocks, plan, nil
}

func (r *Reader) Select(ctx context.Context, req prom.SelectRequest) ([]prom.SelectSeries, error) {
	return r.SelectWithLimits(ctx, req, prom.QueryLimits{})
}

// SelectWithLimits applies request-local tenant bounds before publishing any result.
func (r *Reader) SelectWithLimits(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits) ([]prom.SelectSeries, error) {
	rows, _, err := r.selectWithLimits(ctx, req, limits, false, 0)
	return rows, err
}

// SelectPackedWithLimits uses the same query and merge as SelectWithLimits,
// returning response-owned columns for eligible float rows.
func (r *Reader) SelectPackedWithLimits(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits) ([]prom.SelectSeries, error) {
	rows, _, err := r.selectWithLimits(ctx, req, limits, true, 0)
	return rows, err
}

// SelectWithChunkBytes caps and reports the original chunk bytes for one select.
func (r *Reader) SelectWithChunkBytes(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits, cap int64) ([]prom.SelectSeries, int64, error) {
	return r.selectWithLimits(ctx, req, limits, false, cap)
}

func (r *Reader) selectWithLimits(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits, packFloats bool, maxChunkBytes int64) ([]prom.SelectSeries, int64, error) {
	var result []prom.SelectSeries
	accounting := queryAccounting{limits: limits, maxChunkBytes: maxChunkBytes}
	err := r.visitSelect(ctx, req, &accounting, func(sets []storage.SeriesSet, plan selectPlan, windows *publicprom.ReadWindows) error {
		var err error
		result, err = collectSelectRows(ctx, sets, req, packFloats, windows)
		return err
	})
	return result, accounting.chunkBytes, err
}

// Keep the ordinary Select snapshot and merge order for negotiated readers.
func (r *Reader) visitSelect(ctx context.Context, req prom.SelectRequest, accounting *queryAccounting, visit func([]storage.SeriesSet, selectPlan, *publicprom.ReadWindows) error) error {
	blocks, plan, err := r.pinSelect(ctx, req)
	if err != nil {
		return err
	}
	defer r.mu.RUnlock()
	if plan.catalogLease != nil {
		var cancel context.CancelFunc
		ctx, cancel = plan.catalogLease.readContext(ctx)
		defer cancel()
	}
	return r.visitPinnedSelect(ctx, req, blocks, plan, accounting, visit)
}

func (r *Reader) visitPinnedSelect(ctx context.Context, req prom.SelectRequest, blocks []sealedBlock, plan selectPlan, accounting *queryAccounting, visit func([]storage.SeriesSet, selectPlan, *publicprom.ReadWindows) error) error {
	var head []sealedBlock
	if r.floatOwner {
		head = blocks[r.floatSealed:]
	}
	return r.visitPinnedBlocks(ctx, req, blocks, head, plan, accounting, visit)
}

// Source-chunk reads can pass a filtered set of blocks and keep the original
// head for classifying limit errors on the same inventory pin.
func (r *Reader) visitPinnedBlocks(ctx context.Context, req prom.SelectRequest, blocks, head []sealedBlock, plan selectPlan, accounting *queryAccounting, visit func([]storage.SeriesSet, selectPlan, *publicprom.ReadWindows) error) error {
	windows := selectReadWindows(req)
	// Limited queries account for the full fetch and clip the merged rows.
	if accounting.limits == (prom.QueryLimits{}) && accounting.maxChunkBytes == 0 {
		plan.windows = windows
		windows = nil
	}

	if req.LabelsOnly {
		// Block-backed discovery charges chunk refs without reading samples.
		// The head membership path below only charges matching series.
		accounting.limits.MaxSamples = 0
	}
	ownerDiscovery := r.floatOwner && !plan.sourceChunks && (req.LabelsOnly || req.Mode == 0 && req.KeepSourceSeries) && accounting.maxChunkBytes == 0
	membershipStart := r.floatArchived
	if ownerDiscovery && req.LabelsOnly && accounting.limits.MaxFetchedChunks > 0 {
		membershipStart = r.floatSealed
	}
	var present map[string]struct{}
	if ownerDiscovery && !req.LabelsOnly {
		present = make(map[string]struct{})
	}
	var sets []storage.SeriesSet
	var membership []sealedBlock
	if ownerDiscovery {
		membership = blocks[membershipStart:]
	}
	var split map[int64]bool
	var writable []sealedBlock
	needChunkMembership := req.LabelsOnly || req.KeepSourceSeries ||
		accounting.limits != (prom.QueryLimits{}) || accounting.maxChunkBytes > 0
	if r.floatOwner && !plan.sourceChunks && needChunkMembership {
		var joinWritable bool
		writableEnd := len(blocks)
		if req.LabelsOnly && accounting.limits.MaxFetchedChunks > 0 {
			// Writable head discovery reports membership without fetching chunks.
			writableEnd = r.floatSealed
		}
		split, joinWritable = archiveFragmentRanges(blocks[:r.floatArchived], blocks[r.floatArchived:writableEnd], plan)
		if joinWritable {
			writable = blocks[r.floatArchived:writableEnd]
			blocks = blocks[:r.floatArchived]
			if membershipStart < writableEnd {
				membership = nil
			}
		}
	}
	if r.floatOwner && r.activePostings.budget != 0 && !plan.sourceChunks && len(blocks) >= r.floatSealed &&
		slices.ContainsFunc(blocks[r.floatArchived:r.floatSealed], plan.matchesBlock) {
		var err error
		plan.activeSeals, err = r.selectActivePostings(ctx, plan, blocks[r.floatArchived:r.floatSealed])
		if err != nil {
			return err
		}
	}
	if plan.activeSeals == nil && !ownerDiscovery && accounting.limits.MaxFetchedSeries > 0 && accounting.series == nil {
		// Parts in a single block have disjoint row keys. Use the counter
		// only if a cutover read has not already recorded history keys.
		matching := 0
		for _, b := range blocks {
			if plan.matchesBlock(b) {
				matching++
				if matching == 2 {
					break
				}
			}
		}
		accounting.uniqueRows = matching == 1
	}
	var ahead *s3SealLookahead
	if !r.floatOwner && plan.s3Reads != nil {
		readCtx, cancel := context.WithCancel(ctx)
		ahead = &s3SealLookahead{ctx: readCtx, cancel: cancel}
		defer ahead.close()
	}
	var fragments []sealedBlock
	for i := 0; i < len(blocks); i++ {
		if plan.activeSeals != nil && i == r.floatArchived {
			if req.LabelsOnly && ownerDiscovery && membershipStart <= i {
				i = r.floatSealed - 1
				continue
			}
			group := !req.LabelsOnly && !slices.ContainsFunc(blocks[:i], plan.matchesBlock) &&
				!slices.ContainsFunc(blocks[r.floatSealed:], plan.matchesBlock)
			active, err := r.selectActiveSeals(ctx, plan, accounting, present, group, blocks[r.floatArchived:r.floatSealed])
			if err != nil {
				return r.classifyBlockLimit(ctx, err, plan, head)
			}
			sets = append(sets, active...)
			i = r.floatSealed - 1
			continue
		}
		b := &blocks[i]
		if isArchiveFragment(*b, split, plan.tenant) {
			fragments = append(fragments, *b)
			continue
		}
		recent := ownerDiscovery && i >= membershipStart
		if recent && req.LabelsOnly || !plan.matchesBlock(*b) {
			continue
		}
		blockPlan := plan
		if ahead != nil {
			blockPlan.s3Batch = ahead.batch(i, blocks, plan, r.caches)
		}
		rows, err := r.selectBlock(ctx, b, blockPlan, accounting)
		if err != nil {
			if !r.floatOwner {
				return err
			}
			if i >= r.floatSealed {
				return markHeadQueryLimit(err)
			}
			return r.classifyBlockLimit(ctx, err, plan, head)
		}
		if recent {
			rows = slices.DeleteFunc(rows, func(row storage.Series) bool {
				if len(row.(*historicalSeries).points) == 0 {
					return true
				}
				present[string(row.Labels().Bytes(nil))] = struct{}{}
				return false
			})
		}
		// Batch ranges are disjoint and ordered within the source block. One
		// set per source block retains the provenance used for duplicate samples.
		sets = append(sets, &importedSeriesSet{remaining: rows})
	}
	if len(fragments) != 0 {
		var rows []storage.Series
		err := r.visitOwnerSourceChunks(ctx, append(fragments, writable...), plan, func(key labels.Labels, chunks []sourceChunk) error {
			var err error
			rows, err = selectTypedHeadRow(ctx, key, sourceRun{chunks: chunks}, plan, accounting, rows)
			return err
		})
		if err != nil {
			return r.classifyBlockLimit(ctx, err, plan, head)
		}
		sets = append(sets, &importedSeriesSet{remaining: rows})
	}
	if len(membership) != 0 {
		rows, err := r.ownerMembership(ctx, membership, plan, accounting, present)
		if err != nil {
			return markMatchingHeadLimit(err, plan, blocks[r.floatSealed:])
		}
		sets = append(sets, &importedSeriesSet{remaining: rows})
	}
	return visit(sets, plan, windows)
}

func selectReadWindows(req prom.SelectRequest) *publicprom.ReadWindows {
	windows, ok := req.ReadWindows()
	if !ok || req.LabelsOnly || windows.Covers(req.Start, req.End) {
		return nil
	}
	return &windows
}

func collectSelectRows(ctx context.Context, sets []storage.SeriesSet, req prom.SelectRequest, packFloats bool, windows *publicprom.ReadWindows) ([]prom.SelectSeries, error) {
	var out []prom.SelectSeries
	lease := selectmem.From(ctx)
	err := visitMergedSelectRows(ctx, sets, req.LabelsOnly, req.KeepSourceSeries, windows, func(row prom.SelectSeries, owned bool) error {
		if err := selectmem.Grow(ctx, lease, &out, 1); err != nil {
			return err
		}
		if packFloats {
			block, err := packSelectFloats(ctx, row.Samples)
			if err != nil {
				return err
			}
			if block != nil {
				row.Packed, row.Samples = block, nil
				out = append(out, row)
				return nil
			}
		}
		// Copy only rows backed by the reusable merge buffer.
		if !owned {
			if err := lease.Charge(ctx, int64(len(row.Samples))*int64(unsafe.Sizeof(sample{}))); err != nil {
				return err
			}
			row.Samples = slices.Clone(row.Samples)
		}
		out = append(out, row)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func visitMergedSelectRows(ctx context.Context, sets []storage.SeriesSet, labelsOnly, keepSourceSeries bool, windows *publicprom.ReadWindows, visit func(prom.SelectSeries, bool) error) error {
	if labelsOnly {
		merged := storage.NewMergeSeriesSet(sets, 0, storage.ChainedSeriesMerge)
		for merged.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := visit(prom.SelectSeries{Labels: merged.At().Labels()}, true); err != nil {
				return err
			}
		}
		return errors.Join(ctx.Err(), merged.Err())
	}
	return visitImportedSeries(ctx, sets, keepSourceSeries, func(key labels.Labels, points []sample, owned bool) error {
		row, keep := selectSampleRow(key, points, windows, keepSourceSeries)
		if !keep {
			return nil
		}
		return visit(row, owned)
	})
}

func selectSampleRow(key labels.Labels, points []sample, windows *publicprom.ReadWindows, keepSourceSeries bool) (prom.SelectSeries, bool) {
	if windows != nil {
		points = clipReadWindows(points, *windows)
	}
	return prom.SelectSeries{Labels: key, Samples: points[:len(points):len(points)]}, len(points) != 0 || keepSourceSeries
}
