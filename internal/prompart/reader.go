package prompart

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"sync"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"golang.org/x/sync/errgroup"
)

// Reader owns a fixed snapshot of verified local TSDB inventories. Imported
// part files must remain immutable while open. A new inventory requires a
// new Reader.
type Reader struct {
	mu     sync.RWMutex // Each request pins the snapshot until it finishes.
	blocks []sealedBlock
}

type sealedBlock struct {
	manifest importedInventory
	parts    []sealedPart
}

type sealedPart struct {
	desc   partDescriptor
	rows   []sealedRow
	data   *os.File
	frames []int64 // Stored offset of each fixed-size raw data frame.
}

type sealedRow struct {
	key labels.Labels
	run
}

// OpenReader accepts a committed block inventory directory or the import
// root passed to prom-blockimport. Every block and part must verify before
// the snapshot is published.
func OpenReader(ctx context.Context, dir string) (_ *Reader, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	reader := &Reader{blocks: make([]sealedBlock, 0)}
	defer func() {
		if err != nil {
			err = errors.Join(err, reader.Close())
		}
	}()
	_, err = root.Lstat(manifestName)
	if err == nil {
		b, err := openSealedBlock(ctx, root)
		if err != nil {
			return nil, err
		}
		reader.blocks = append(reader.blocks, b)
		return reader, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	imported, err := root.OpenRoot(filepath.Join(intakeGroup, "imported"))
	if err != nil {
		return nil, fmt.Errorf("open committed inventories: %w", err)
	}
	defer imported.Close()
	entries, err := fs.ReadDir(imported.FS(), ".")
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		id, err := ulid.ParseStrict(entry.Name())
		if !entry.IsDir() || err != nil || id.String() != entry.Name() {
			return nil, fmt.Errorf("invalid imported block directory %q", entry.Name())
		}
		block, err := imported.OpenRoot(entry.Name())
		if err != nil {
			return nil, err
		}
		b, err := openSealedBlock(ctx, block)
		block.Close()
		if err != nil {
			return nil, fmt.Errorf("open inventory %s: %w", entry.Name(), err)
		}
		reader.blocks = append(reader.blocks, b)
		if b.manifest.Block != entry.Name() {
			return nil, fmt.Errorf("inventory block does not match directory %q", entry.Name())
		}
	}
	if len(reader.blocks) == 0 {
		return nil, errors.New("no committed Prometheus inventories")
	}
	slices.SortFunc(reader.blocks, func(a, b sealedBlock) int {
		return cmp.Or(cmp.Compare(a.manifest.SourceBounds.MinTime, b.manifest.SourceBounds.MinTime),
			cmp.Compare(a.manifest.Block, b.manifest.Block))
	})
	return reader, nil
}

func openSealedBlock(ctx context.Context, root *os.Root) (_ sealedBlock, err error) {
	m, err := readInventory(root)
	if err != nil {
		return sealedBlock{}, fmt.Errorf("read committed inventory: %w", err)
	}
	if err := validateInventoryFiles(root, m); err != nil {
		return sealedBlock{}, err
	}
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
			part, err := openSealedPart(openCtx, root, m, entry)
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
	for _, part := range b.parts {
		if len(part.rows) == 0 {
			continue
		}
		if order.seen && labels.Compare(order.previous, part.rows[0].key) >= 0 {
			return sealedBlock{}, errors.New("unordered source row keys across parts")
		}
		order.previous, order.seen = part.rows[len(part.rows)-1].key, true
	}
	return b, nil
}

func openSealedPart(ctx context.Context, root *os.Root, m importedInventory, entry inventoryPart) (_ sealedPart, err error) {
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
	defer func() {
		if err != nil {
			err = errors.Join(err, p.data.close())
		} else {
			p.data.frames.dec.Close() // Transfer only the pinned data file.
		}
	}()
	defer func() { err = errors.Join(err, p.index.close()) }()
	if err := validateInventoryPart(root, m, entry, p.desc); err != nil {
		return sealedPart{}, err
	}

	// Do not allocate based on the untrusted row count alone. Read from the
	// checked index, and grow only for rows that are actually present.
	out := sealedPart{desc: p.desc, data: p.data.f}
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
		out.rows = append(out.rows, sealedRow{key: key, run: row})
	}
	if p.offset != p.rawBytes {
		return sealedPart{}, errors.New("sealed data length differs from sample runs")
	}
	if err := p.index.finish(); err != nil {
		return sealedPart{}, err
	}
	out.frames, err = verifyDataFrames(ctx, out.data, out.desc)
	if err != nil {
		return sealedPart{}, err
	}
	return out, nil
}

func (b sealedBlock) close() error {
	var err error
	for _, part := range b.parts {
		if part.data != nil {
			err = errors.Join(err, part.data.Close())
		}
	}
	return err
}

// Close waits for selects that pinned the snapshot, then closes the data
// files. Future selects fail with os.ErrClosed.
func (r *Reader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	var err error
	for _, block := range r.blocks {
		err = errors.Join(err, block.close())
	}
	r.blocks = nil
	return err
}

func (r *Reader) pinSelect(ctx context.Context, req prom.SelectRequest) ([]sealedBlock, []*labels.Matcher, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	matchers, err := req.CompileMatchers()
	if err != nil {
		return nil, nil, err
	}
	if err := validateSelect(req.Tenant, req.Start, req.End, matchers); err != nil {
		return nil, nil, fmt.Errorf("%w: %v", prom.ErrInvalidSelect, err)
	}
	r.mu.RLock()
	if r.blocks == nil {
		r.mu.RUnlock()
		return nil, nil, os.ErrClosed
	}
	return r.blocks, matchers, nil
}

func (b sealedBlock) matches(req prom.SelectRequest) bool {
	m := b.manifest
	return m.Tenant == req.Tenant && m.SourceBounds.MinTime <= req.End && m.SourceBounds.MaxTime > req.Start
}

func (r *Reader) Select(ctx context.Context, req prom.SelectRequest) ([]prom.SelectSeries, error) {
	return r.SelectWithLimits(ctx, req, prom.QueryLimits{})
}

// SelectWithLimits applies request-local tenant bounds before publishing any result.
func (r *Reader) SelectWithLimits(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits) ([]prom.SelectSeries, error) {
	blocks, matchers, err := r.pinSelect(ctx, req)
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
		if !b.matches(req) {
			continue
		}
		var rows []storage.Series
		for _, part := range b.parts {
			var err error
			rows, err = part.selectRows(ctx, req, matchers, &accounting, rows)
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

func (p sealedPart) selectRows(ctx context.Context, req prom.SelectRequest, matchers []*labels.Matcher, accounting *queryAccounting, rows []storage.Series) ([]storage.Series, error) {
	data := partFrameCursor{ctx: ctx, part: p}
	defer data.close()
	var runData bytes.Buffer
	var sealed sourceRun
	var source sourceChunkReader
	var decoder sampleDecoder
	for _, row := range p.rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if row.MaxMS < req.Start || row.MinMS > req.End || !matchLabels(row.key, matchers) {
			continue
		}
		if err := data.seek(row.Offset); err != nil {
			return nil, err
		}
		runData.Reset()
		if _, err := runData.ReadFrom(io.LimitReader(&data, int64(row.Bytes))); err != nil {
			return nil, err
		}
		if uint64(runData.Len()) != row.Bytes {
			return nil, io.ErrUnexpectedEOF
		}
		if err := source.readRun(runData.Bytes(), p.desc.blockBounds(), &sealed, !req.LabelsOnly); err != nil {
			return nil, err
		}
		if sealed.chunks[0].MinTime != row.MinMS || sealed.chunks[len(sealed.chunks)-1].MaxTime != row.MaxMS {
			return nil, errors.New("source chunks do not cover run bounds")
		}
		count := countSourceChunks(sealed, req.Start, req.End)
		if count == 0 {
			continue
		}
		if err := accounting.addSeries(row.key); err != nil {
			return nil, err
		}
		if req.LabelsOnly {
			rows = append(rows, &storage.SeriesEntry{Lset: row.key})
			continue
		}
		if err := accounting.addChunks(count); err != nil {
			return nil, err
		}
		points, err := decoder.decode(ctx, sealed)
		if err != nil {
			return nil, err
		}
		first := sort.Search(len(points), func(i int) bool { return points[i].Timestamp >= req.Start })
		last := sort.Search(len(points), func(i int) bool { return points[i].Timestamp > req.End })
		if err := accounting.addSamples(int64(last - first)); err != nil {
			return nil, err
		}
		selected := importedSamples(slices.Clone(points[first:last]))
		rows = append(rows, &storage.SeriesEntry{
			Lset: row.key,
			SampleIteratorFn: func(chunkenc.Iterator) chunkenc.Iterator {
				return storage.NewListSeriesIterator(selected)
			},
		})
	}
	return rows, nil
}
