package prompart

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/go-graphite/go-carbon/mimirblocks"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

// historySync serializes discovery in one worker. Readers only lock while
// acquiring a generation; opening blocks never holds the publication lock.
type historySync struct {
	source   *mimirblocks.BlockSource
	interval time.Duration
	timeout  time.Duration
	logger   *zap.Logger
	cancel   context.CancelFunc
	done     chan struct{}

	mu        sync.Mutex
	current   *historyGeneration
	readErr   error
	blockRefs map[*mimirblocks.Block]int
}

type historyGeneration struct {
	snapshot *mimirblocks.BlockSnapshot
	refs     int // One reference held by current, plus one per reader.
}

type historyLease struct {
	live       *historySync
	generation *historyGeneration
}

func (s HistorySource) openLive(ctx context.Context, tenant string) (*historySync, error) {
	timeout := 5 * time.Minute
	if s.S3Bucket != nil && s.S3Bucket.StartupTimeout > 0 {
		timeout = s.S3Bucket.StartupTimeout
	}
	if s.StartupTimeout > 0 {
		timeout = min(timeout, s.StartupTimeout)
	}
	startup, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	source, err := mimirblocks.OpenBlockSource(startup, s.FileBucket, s.S3Bucket, s.Sync, s.CutoverMS, s.IndexLookupCacheBytes)
	if err != nil {
		return nil, err
	}
	lifetime, stop := context.WithCancel(context.Background())
	h := &historySync{
		source: source, interval: s.Sync.SyncInterval, timeout: timeout,
		logger: zapwriter.Logger("prom.history").With(zap.String("tenant", tenant)),
		cancel: stop, done: make(chan struct{}), blockRefs: make(map[*mimirblocks.Block]int),
	}
	h.refresh(startup, time.Now())
	if err := ctx.Err(); err != nil {
		stop()
		close(h.done)
		return nil, errors.Join(err, h.close())
	}
	go h.run(lifetime)
	return h, nil
}

func (h *historySync) run(ctx context.Context) {
	defer close(h.done)
	ticker := time.NewTicker(h.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			refresh, cancel := context.WithTimeout(ctx, h.timeout)
			h.refresh(refresh, time.Now())
			cancel()
		}
	}
}

var errHistoryStarting = errors.New("waiting for first history generation")

func (h *historySync) ready() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.current != nil {
		return nil
	}
	if h.readErr != nil {
		return h.readErr
	}
	return errHistoryStarting
}

func (h *historySync) refresh(ctx context.Context, now time.Time) {
	var previous *mimirblocks.BlockSnapshot
	if h.current != nil {
		previous = h.current.snapshot
	}
	before := h.source.DiscoveryCounts()
	next, err := h.source.Sync(ctx, previous, now)
	counts := h.source.DiscoveryCounts()
	fields := []zap.Field{
		zap.Uint64("meta_gets_total", counts.MetaGets),
		zap.Uint64("missing_blocks_total", counts.MissingBlocks),
		zap.Uint64("mimir_sparse_hits_total", counts.MimirSparseHits),
		zap.Uint64("mimir_sparse_fallbacks_total", counts.MimirSparseFallbacks),
		zap.Duration("duration", time.Since(now)),
	}
	if err != nil {
		var stale *mimirblocks.StaleBucketIndexError
		h.mu.Lock()
		// Retain the last complete generation across transient failures.
		// An observed stale index immediately gates reads until recovery.
		if h.current == nil || errors.As(err, &stale) {
			h.readErr = err
		}
		h.mu.Unlock()
		if ctx.Err() == nil || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			fields = append(fields, zap.Error(err))
			if cause := errors.Unwrap(err); cause != nil {
				fields = append(fields, zap.NamedError("cause", cause))
			}
			h.logger.Warn("History bucket refresh failed", fields...)
		}
		return
	}
	h.mu.Lock()
	old := h.current
	for _, block := range next.Blocks {
		h.blockRefs[block]++
	}
	h.current = &historyGeneration{snapshot: next, refs: 1}
	h.readErr = nil
	retired := h.releaseLocked(old)
	h.mu.Unlock()
	h.closeRetired(retired)
	h.source.Warm(next)
	fields = append(fields, zap.Int("blocks", len(next.Blocks)))
	switch {
	case previous == nil:
		h.logger.Info("Published first history generation", fields...)
	case counts.MissingBlocks != before.MissingBlocks:
		h.logger.Info("Refreshed history bucket with missing blocks", fields...)
	default:
		h.logger.Debug("Refreshed history bucket", fields...)
	}
}

func (m historyMount) acquire() ([]*mimirblocks.Block, historyLease, error) {
	if m.live == nil {
		return m.blocks, historyLease{}, nil
	}
	h := m.live
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.readErr != nil {
		return nil, historyLease{}, h.readErr
	}
	current := h.current
	if current == nil {
		return nil, historyLease{}, errHistoryStarting
	}
	blocks, err := current.snapshot.ForQuery(time.Now())
	if err != nil {
		return nil, historyLease{}, err
	}
	current.refs++
	return blocks, historyLease{live: h, generation: current}, nil
}

func (l historyLease) release() {
	if l.live == nil {
		return
	}
	h := l.live
	h.mu.Lock()
	retired := h.releaseLocked(l.generation)
	h.mu.Unlock()
	h.closeRetired(retired)
}

func (h *historySync) releaseLocked(generation *historyGeneration) []*mimirblocks.Block {
	if generation == nil {
		return nil
	}
	generation.refs--
	if generation.refs != 0 {
		return nil
	}
	var retired []*mimirblocks.Block
	for _, block := range generation.snapshot.Blocks {
		h.blockRefs[block]--
		if h.blockRefs[block] == 0 {
			delete(h.blockRefs, block)
			retired = append(retired, block)
		}
	}
	return retired
}

func (h *historySync) closeRetired(blocks []*mimirblocks.Block) {
	if err := closeHistoryBlocks(blocks); err != nil {
		h.logger.Warn("Closing retired history blocks failed", zap.Error(err))
	}
}

func (h *historySync) close() error {
	// HistoryReader holds its exclusive lifetime lock, so all query leases
	// are already released. The worker can still be opening a generation.
	h.cancel()
	<-h.done
	return errors.Join(closeHistoryBlocks(h.releaseLocked(h.current)), h.source.Close())
}

func closeHistoryBlocks(blocks []*mimirblocks.Block) error {
	var err error
	for _, block := range blocks {
		err = errors.Join(err, block.Close())
	}
	return err
}
