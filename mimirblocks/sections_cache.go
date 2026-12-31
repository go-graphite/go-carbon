package mimirblocks

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lomik/zapwriter"
	"github.com/prometheus/prometheus/tsdb/fileutil"
	"go.uber.org/zap"
)

// The existing index-sections budget covers restored files, in-flight writes
// and files mapped by readers of a retired snapshot.
type sectionsCache struct {
	dir       string
	lock      fileutil.Releaser
	refs      atomic.Int64
	workers   chan struct{}
	mu        sync.Mutex
	remaining int64
	active    map[string]bool
	keepIdle  bool
	files     map[string]*sectionFile
}

type sectionFile struct {
	cost  int64
	users int
	done  chan struct{}
	valid bool
}

func openSectionsCache(dir string, budget int64) (_ *sectionsCache, err error) {
	lock, _, err := fileutil.Flock(filepath.Join(dir, "sections-lock"))
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, lock.Release())
		}
	}()
	c := &sectionsCache{
		dir: dir, lock: lock, workers: make(chan struct{}, 2),
		remaining: budget, files: make(map[string]*sectionFile),
	}
	c.refs.Store(1)
	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, entry := range files {
		name := entry.Name()
		if strings.HasPrefix(name, ".sections-tmp-") {
			if err := os.Remove(filepath.Join(dir, name)); err != nil {
				return nil, err
			}
			continue
		}
		if !strings.HasSuffix(name, ".header"+sectionsExt) {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return nil, err
		}
		var cost int64
		if info.Mode().IsRegular() && info.Size() >= sectionsFixed {
			cost = restoredSectionsCost(filepath.Join(dir, name), info.Size())
		}
		if cost == 0 || cost > c.remaining {
			if err := os.Remove(filepath.Join(dir, name)); err != nil {
				return nil, err
			}
			continue
		}
		c.files[name] = &sectionFile{cost: cost, valid: true}
		c.remaining -= cost
	}
	return c, nil
}

func (c *sectionsCache) release() error {
	if c.refs.Add(-1) == 0 {
		return c.lock.Release()
	}
	return nil
}

func (c *sectionsCache) setActive(names map[string]bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.active = names
	for name, entry := range c.files {
		if entry.users == 0 && !names[name] {
			c.remove(name, entry)
		}
	}
}

// Keep an unremovable file charged. The caller holds mu.
func (c *sectionsCache) remove(name string, entry *sectionFile) {
	err := os.Remove(filepath.Join(c.dir, name))
	if err == nil || errors.Is(err, os.ErrNotExist) {
		delete(c.files, name)
		c.remaining += entry.cost
	}
}

func (c *sectionsCache) reserve(name string, cost int64) (*sectionFile, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry := c.files[name]
	if entry != nil && entry.users != 0 {
		entry.users++
		return entry, false
	}
	if entry != nil && entry.cost != cost {
		c.remove(name, entry)
		if c.files[name] != nil {
			return nil, false
		}
		entry = nil
	}
	if entry == nil {
		if cost > c.remaining {
			return nil, false
		}
		entry = &sectionFile{cost: cost}
		c.files[name] = entry
		c.remaining -= cost
	}
	entry.users = 1
	entry.done = make(chan struct{})
	return entry, true
}

func (c *sectionsCache) unpin(name string, entry *sectionFile) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry.users--
	if entry.users != 0 {
		return
	}
	if !c.keepIdle && !c.active[name] {
		c.remove(name, entry)
	} else if !entry.valid {
		// A shutdown during validation must preserve a complete file from
		// the previous process. Only refund a reservation with no file.
		if _, err := os.Lstat(filepath.Join(c.dir, name)); errors.Is(err, os.ErrNotExist) {
			delete(c.files, name)
			c.remaining += entry.cost
		}
	}
}

// A block can outlive the context used to discover it. Close cancels its job
// before unmapping the sparse header or releasing the disk cache lock.
func (s *sparseIndex) startSections(c *sectionsCache, timeout time.Duration) {
	symbols, postings, size := sectionSize(s.mappedHeader)
	if symbols < 0 || postings < 0 || size > int64(int(^uint(0)>>1)) {
		return
	}
	name := cacheName(s.object.id) + sectionsExt
	entry, owner := c.reserve(name, diskPageCost(size))
	if entry == nil {
		return
	}
	if timeout == 0 {
		timeout = 5 * time.Minute
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	c.refs.Add(1)
	s.sectionsDone = done
	s.closeSections = func() error {
		cancel()
		<-s.sectionsDone
		var err error
		if local := s.sections.Load(); local != nil {
			err = local.file.Close()
			c.unpin(name, entry)
		}
		return errors.Join(err, c.release())
	}
	go func() {
		defer close(done)
		namePath := filepath.Join(c.dir, name)
		var loaded *indexSections
		if owner {
			loaded = c.materialize(ctx, timeout, namePath, s)
			entry.valid = loaded != nil
			close(entry.done)
		} else {
			select {
			case <-entry.done:
				if entry.valid {
					loaded, _ = openIndexSections(ctx, namePath, s.object, s.mappedHeader)
				}
			case <-ctx.Done():
			}
		}
		if loaded == nil {
			c.unpin(name, entry)
			return
		}
		s.sections.Store(loaded)
	}()
}

func (c *sectionsCache) materialize(ctx context.Context, timeout time.Duration, name string, s *sparseIndex) *indexSections {
	select {
	case c.workers <- struct{}{}:
		defer func() { <-c.workers }()
	case <-ctx.Done():
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if loaded, err := openIndexSections(ctx, name, s.object, s.mappedHeader); err == nil {
		return loaded
	}
	if ctx.Err() != nil {
		return nil
	}
	// The reservation covers one file. Remove a damaged copy before writing
	// a replacement. No reader can map it until the owner's result is ready.
	if err := os.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil
	}
	err := buildIndexSections(ctx, name, s.object, s.mappedHeader, sectionRunBytes)
	if err == nil {
		var loaded *indexSections
		loaded, err = openIndexSections(ctx, name, s.object, s.mappedHeader)
		if err == nil {
			return loaded
		}
	}
	if ctx.Err() == nil {
		zapwriter.Logger("mimirblocks").Warn("Using sparse lookups after local index sections miss",
			zap.String("object", s.object.key), zap.Error(err))
	}
	return nil
}
