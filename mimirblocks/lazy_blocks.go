package mimirblocks

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lomik/zapwriter"
	"github.com/prometheus/prometheus/tsdb/fileutil"
	"go.uber.org/zap"
)

// A live snapshot owns descriptors. The source owns opened blocks and keeps
// them mapped only while resident in the bounded cache.
type lazyBlock struct {
	source   *lazyBlocks
	files    blockFiles
	missing  atomic.Bool
	resident atomic.Pointer[blockOpen]
	opened   bool // protected by source.mu
}

type lazyBlocks struct {
	bucket    *S3Bucket
	discovery *blockDiscovery
	cfg       S3Config
	pages     *pageCache
	lookups   *indexLookups
	dir       string
	lock      fileutil.Releaser
	slots     chan struct{}
	warmSlots chan struct{}

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu          sync.Mutex
	blocks      map[string]*blockOpen
	files       map[string]*indexFiles
	headerBytes int64
	changed     chan struct{}
	waiters     atomic.Int32

	// Only the snapshot publisher resets warming.
	stopWarm context.CancelFunc
}

type blockOpen struct {
	files      blockFiles
	descriptor *lazyBlock
	done       chan struct{}
	users      atomic.Int64 // -1 after eviction
	lastUsed   atomic.Int64
	block      *Block
	err        error
	entry      *indexFiles
}

type indexFiles struct {
	name  string
	size  int64
	mtime int64
	owner *blockOpen
}

var (
	errWarmCacheFull       = errors.New("history cache has no room for warming")
	errMissingHistoryBlock = fmt.Errorf("history block disappeared before its first open: %w", fs.ErrNotExist)
)

func newLazyBlocks(bucket *S3Bucket, cfg S3Config, lookupBudget int64, discovery *blockDiscovery) (_ *lazyBlocks, err error) {
	n := cfg.BlockOpenConcurrency
	if n == 0 {
		n = 4
	}
	dir := filepath.Join(cfg.CacheDir, "mimirblocks-v1")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	lock, _, err := fileutil.Flock(filepath.Join(dir, "lock"))
	if err != nil {
		return nil, fmt.Errorf("lock sparse header cache: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &lazyBlocks{
		bucket: bucket, discovery: discovery, cfg: cfg, pages: newPageCache(cfg.PageCacheBytes), dir: dir, lock: lock,
		ctx: ctx, cancel: cancel, slots: make(chan struct{}, n), warmSlots: make(chan struct{}, max(1, n-1)),
		blocks: make(map[string]*blockOpen), files: make(map[string]*indexFiles), changed: make(chan struct{}),
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, s.close())
		}
	}()
	if err := s.loadCache(); err != nil {
		return nil, err
	}
	if err := s.makeRoom(0, false); err != nil {
		return nil, err
	}
	if cfg.DiskPageCacheBytes > 0 {
		if err := attachDiskPages(s.pages, cfg, 1); err != nil {
			return nil, err
		}
	}
	if cfg.IndexSectionsCacheBytes > 0 {
		sections, err := openSectionsCache(dir, cfg.IndexSectionsCacheBytes)
		if err != nil {
			zapwriter.Logger("mimirblocks").Warn("Cannot open local index sections cache", zap.Error(err))
		} else {
			sections.keepIdle = true
			s.pages.sections = sections
		}
	}
	if lookupBudget > 0 {
		s.lookups = newIndexLookups(lookupBudget)
	}
	return s, nil
}

func (s *lazyBlocks) loadCache() error {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".header-tmp-") {
			if err := os.Remove(filepath.Join(s.dir, entry.Name())); err != nil {
				return err
			}
			continue
		}
		if !strings.HasSuffix(entry.Name(), ".header") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		s.files[entry.Name()] = &indexFiles{name: entry.Name(), size: info.Size(), mtime: info.ModTime().UnixNano()}
		s.headerBytes += info.Size()
	}
	return nil
}

// makeRoom runs with mu held. It checks recency only under pressure, so a
// resident query never touches a shared LRU or waits for an unmap.
func (s *lazyBlocks) makeRoom(size int64, warm bool) error {
	for size > s.cfg.HeaderCacheBytes-s.headerBytes {
		if warm {
			return errWarmCacheFull
		}
		var oldest *indexFiles
		var oldestUse int64
		for _, entry := range s.files {
			if entry.size == 0 {
				continue
			}
			used := entry.mtime
			if owner := entry.owner; owner != nil {
				if owner.block == nil || owner.users.Load() != 0 {
					continue
				}
				used = owner.lastUsed.Load()
			}
			if oldest == nil || used < oldestUse || used == oldestUse && entry.name < oldest.name {
				oldest, oldestUse = entry, used
			}
		}
		if oldest == nil {
			return errWarmCacheFull
		}
		if owner := oldest.owner; owner != nil {
			if !owner.users.CompareAndSwap(0, -1) {
				continue
			}
			delete(s.blocks, owner.files.id)
			owner.descriptor.resident.CompareAndSwap(owner, nil)
			oldest.owner = nil
			oldest.mtime = oldestUse
			if err := owner.block.Close(); err != nil {
				return err
			}
		}
		if err := s.remove(oldest); err != nil {
			return err
		}
		delete(s.files, oldest.name)
	}
	return nil
}

func (s *lazyBlocks) remove(entry *indexFiles) error {
	if err := os.Remove(filepath.Join(s.dir, entry.name)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	s.headerBytes -= entry.size
	entry.size = 0
	return nil
}

// notify runs under mu and allocates only while cache admission is waiting.
func (s *lazyBlocks) notify() {
	if s.waiters.Load() != 0 {
		close(s.changed)
		s.changed = make(chan struct{})
	}
}

func (f *blockOpen) pinResident() bool {
	for users := f.users.Load(); users >= 0; users = f.users.Load() {
		if f.users.CompareAndSwap(users, users+1) {
			f.lastUsed.Store(time.Now().UnixNano())
			return true
		}
	}
	return false
}

func (f *blockOpen) release() {
	s := f.descriptor.source
	if f.users.Add(-1) == 0 && s.waiters.Load() != 0 {
		s.mu.Lock()
		s.notify()
		s.mu.Unlock()
	}
}

func (s *lazyBlocks) acquire(ctx context.Context, descriptor *lazyBlock, beforeWait func()) (*blockOpen, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if f := descriptor.resident.Load(); f != nil && f.pinResident() {
		return f, nil
	}
	for {
		f, err := s.findOrStart(ctx, descriptor, false)
		if err != nil {
			return nil, err
		}
		if beforeWait != nil {
			beforeWait()
			beforeWait = nil
		}
		err = s.waitOpen(ctx, descriptor.files, f)
		if err == nil {
			f.lastUsed.Store(time.Now().UnixNano())
			return f, nil
		}
		f.release()
		// Foreground demand may evict idle entries after warming hits its budget.
		if !errors.Is(err, errWarmCacheFull) {
			return nil, err
		}
	}
}

func (s *lazyBlocks) waitOpen(ctx context.Context, files blockFiles, f *blockOpen) error {
	if files.min != f.files.min || files.max != f.files.max {
		return fmt.Errorf("block %s: immutable time range changed", files.id)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-f.done:
		return f.err
	}
}

func (s *lazyBlocks) findOrStart(ctx context.Context, descriptor *lazyBlock, warm bool) (*blockOpen, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	files := descriptor.files
	s.mu.Lock()
	if descriptor.missing.Load() {
		s.mu.Unlock()
		return nil, errMissingHistoryBlock
	}
	f := s.pin(files.id)
	s.mu.Unlock()
	if f != nil {
		return f, nil
	}

	if warm {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.ctx.Done():
			return nil, os.ErrClosed
		case s.warmSlots <- struct{}{}:
		}
	}
	select {
	case <-ctx.Done():
		s.releaseWarmSlot(warm)
		return nil, ctx.Err()
	case <-s.ctx.Done():
		s.releaseWarmSlot(warm)
		return nil, os.ErrClosed
	case s.slots <- struct{}{}:
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if f = s.pin(files.id); f != nil {
		<-s.slots
		s.releaseWarmSlot(warm)
		return f, nil
	}
	if descriptor.missing.Load() {
		<-s.slots
		s.releaseWarmSlot(warm)
		return nil, errMissingHistoryBlock
	}
	f = s.newOpen(descriptor)
	f.users.Store(1)
	s.wg.Go(func() { s.open(f, warm) })
	return f, nil
}

// tryPrefetch starts a shared open only when the warmer's capacity is free.
// The open uses warm admission so it cannot evict other headers or wait for
// the current visit to release its pin. A later demand can retry admission.
func (s *lazyBlocks) tryPrefetch(ctx context.Context, descriptor *lazyBlock) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if descriptor.missing.Load() || s.blocks[descriptor.files.id] != nil {
		return true
	}
	if ctx.Err() != nil || s.ctx.Err() != nil {
		return false
	}
	select {
	case s.warmSlots <- struct{}{}:
	default:
		return false
	}
	select {
	case s.slots <- struct{}{}:
	default:
		s.releaseWarmSlot(true)
		return false
	}
	f := s.newOpen(descriptor)
	s.wg.Go(func() { s.open(f, true) })
	return true
}

// newOpen registers an open under mu before the caller starts its goroutine.
func (s *lazyBlocks) newOpen(descriptor *lazyBlock) *blockOpen {
	f := &blockOpen{files: descriptor.files, descriptor: descriptor, done: make(chan struct{})}
	s.blocks[f.files.id] = f
	return f
}

func (s *lazyBlocks) pin(id string) *blockOpen {
	f := s.blocks[id]
	if f != nil {
		f.users.Add(1)
	}
	return f
}

func (s *lazyBlocks) releaseWarmSlot(warm bool) {
	if warm {
		<-s.warmSlots
	}
}

func (s *lazyBlocks) open(f *blockOpen, warm bool) {
	defer s.releaseWarmSlot(warm)
	defer func() { <-s.slots }()
	timeout := s.cfg.StartupTimeout
	if timeout == 0 {
		timeout = 5 * time.Minute
	}
	ctx, cancel := context.WithTimeout(s.ctx, timeout)
	defer cancel()
	b, err := s.openBlock(ctx, f, warm)
	s.mu.Lock()
	defer s.mu.Unlock()
	f.block, f.err = b, err
	if err == nil {
		f.descriptor.opened = true
		f.lastUsed.Store(time.Now().UnixNano())
		f.descriptor.resident.Store(f)
	} else {
		var missing *missingBlockObject
		// Match eager discovery for a block that disappeared before its
		// first successful open. Later read failures still reach callers.
		if !f.descriptor.opened && errors.As(err, &missing) && s.discovery.skip(f.files.id, err) {
			f.descriptor.missing.Store(true)
			f.err = errMissingHistoryBlock
		}
	}
	if err != nil {
		delete(s.blocks, f.files.id)
		if f.entry != nil {
			f.entry.owner = nil
		}
	}
	close(f.done)
	s.notify()
}

func (s *lazyBlocks) openBlock(ctx context.Context, f *blockOpen, warm bool) (_ *Block, err error) {
	meta := f.files
	obj, err := openRemoteObject(ctx, s.bucket, path.Join(meta.id, "index"), s.pages)
	if err != nil {
		return nil, requiredBlockObject(err)
	}
	s.mu.Lock()
	nameKey := cacheName(obj.id)
	entry := s.files[nameKey]
	if entry == nil {
		entry = &indexFiles{name: nameKey}
		s.files[nameKey] = entry
	}
	entry.owner, f.entry = f, entry
	s.mu.Unlock()
	hc := headerCache{dir: s.dir, remaining: s.cfg.HeaderCacheBytes}
	name := filepath.Join(s.dir, entry.name)
	h, err := hc.load(name, obj.size, obj.id)
	missing := errors.Is(err, os.ErrNotExist) || errors.Is(err, errSparseHeader)
	if err != nil && !missing {
		return nil, err
	}

	if missing {
		s.mu.Lock()
		err := s.remove(entry)
		s.mu.Unlock()
		if err != nil {
			return nil, err
		}
		h, err = s.buildHeader(ctx, obj, entry, meta.mimirSparseSize, warm)
		if err != nil {
			return nil, fmt.Errorf("block %s: %w", meta.id, err)
		}
	}
	idx := &sparseIndex{object: obj, mappedHeader: h}
	b := &Block{id: meta.id, min: meta.min, max: meta.max, index: idx, lookups: s.lookups}
	defer func() {
		if err != nil {
			err = errors.Join(err, b.Close())
		}
	}()
	if err := openS3BlockData(ctx, s.bucket, s.pages, b, meta); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if sections := s.pages.sections; sections != nil {
		idx.startSections(sections, s.cfg.StartupTimeout)
	}
	return b, nil
}

func (s *lazyBlocks) buildHeader(ctx context.Context, obj *remoteObject, entry *indexFiles, mimirSize int64, warm bool) (*mappedHeader, error) {
	built, err := buildRemoteHeader(ctx, obj, mimirSize, s.cfg.HeaderCacheBytes, s.cfg.DisableMimirSparseHeader)
	if err != nil {
		return nil, err
	}
	body := built.encode()
	size := int64(len(body) + len(obj.id))
	if size > s.cfg.HeaderCacheBytes {
		return nil, errors.New("sparse header disk budget exceeded")
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.mu.Lock()
		// Publish the waiter before testing for idle entries so a last
		// unpin cannot be lost between the eviction scan and the wait.
		s.waiters.Add(1)
		err := s.makeRoom(size, warm)
		if err == nil {
			entry.size = size
			s.headerBytes += size
		}
		changed := s.changed
		s.mu.Unlock()
		if !errors.Is(err, errWarmCacheFull) || warm {
			s.waiters.Add(-1)
			if err != nil {
				return nil, err
			}
			break
		}
		select {
		case <-ctx.Done():
			s.waiters.Add(-1)
			return nil, ctx.Err()
		case <-changed:
			s.waiters.Add(-1)
		}
	}
	name := filepath.Join(s.dir, entry.name)
	if err := writeHeader(name, body, headerDigest(obj.id, body)); err != nil {
		s.mu.Lock()
		_ = s.remove(entry)
		s.mu.Unlock()
		return nil, err
	}
	cache := headerCache{dir: s.dir, remaining: size}
	return cache.load(name, obj.size, obj.id)
}

func (s *lazyBlocks) warm(snapshot *BlockSnapshot) {
	if s.stopWarm != nil {
		s.stopWarm()
	}
	ctx, cancel := context.WithCancel(s.ctx)
	s.stopWarm = cancel
	s.wg.Go(func() {
		// Give the just-published generation a chance to receive demand.
		timer := time.NewTimer(time.Second)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		blocks, err := snapshot.ForQuery(time.Now())
		if err == nil {
			s.warmBlocks(ctx, blocks)
		}
	})
}

func (s *lazyBlocks) warmBlocks(ctx context.Context, blocks []*Block) {
	workers := make(chan struct{}, cap(s.warmSlots))
	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer wg.Wait()
	for i := len(blocks) - 1; i >= 0; i-- {
		b := blocks[i]
		if b.lazy.resident.Load() != nil {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case workers <- struct{}{}:
		}
		f, err := s.findOrStart(ctx, b.lazy, true)
		if err != nil {
			<-workers
			if errors.Is(err, errMissingHistoryBlock) {
				continue
			}
			return
		}
		wg.Go(func() {
			defer func() { <-workers }()
			err := s.waitOpen(ctx, b.lazy.files, f)
			f.release()
			if errors.Is(err, errWarmCacheFull) {
				cancel()
			}
		})
	}
}

func (s *lazyBlocks) close() error {
	s.cancel()
	s.wg.Wait()
	var err error
	for _, f := range s.blocks {
		err = errors.Join(err, f.block.Close())
	}
	if s.pages.disk != nil {
		err = errors.Join(err, s.pages.disk.release())
	}
	if s.pages.sections != nil {
		err = errors.Join(err, s.pages.sections.release())
	}
	return errors.Join(err, s.lock.Release())
}
