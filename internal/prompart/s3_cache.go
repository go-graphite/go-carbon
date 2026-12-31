package prompart

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/prometheus/prometheus/tsdb/fileutil"
)

const s3CacheObjects = "prom-s3-v1"

type s3Cache struct {
	root   *os.Root
	lock   fileutil.Releaser
	budget int64

	mu           sync.Mutex
	bytes        int64 // Includes both committed entries and reserved staging files.
	pinnedBytes  int64
	pendingBytes int64
	lru          list.List
	entries      map[v2part.Digest]*list.Element
	pending      map[v2part.Digest]struct{}

	receipts list.List
	wake     chan struct{}
	done     chan struct{}
	syncErr  error
}

type s3CacheEntry struct {
	name     string
	key      v2part.Digest
	bytes    int64
	readers  int
	invalid  bool
	restored bool
	// Read the receipt once per process, then check identity on each open.
	receipt *s3Receipt
	queued  *list.Element
}

type s3CacheFile struct {
	cache  *s3Cache
	node   *list.Element
	file   *os.File
	id     indexFileIdentity
	frames []s3FrameRecordData
}

// A private directory and its exclusive lock keep reservations and LRU
// accounting authoritative. Only files in this versioned directory belong to
// the cache. Immutable entries are published with the receipt last.
func openS3Cache(dir string, budget int64) (_ *s3Cache, err error) {
	dir = filepath.Join(dir, s3CacheObjects)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, fmt.Errorf("S3 cache requires a private directory: %s", dir)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, root.Close())
		}
	}()
	lock, _, err := fileutil.Flock(filepath.Join(dir, "lock"))
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, lock.Release())
		}
	}()
	// Detect unsupported file identity and an unwritable directory even when
	// the initial publication contains no object small enough for the budget.
	probe, err := os.CreateTemp(dir, ".pending-")
	if err != nil {
		return nil, err
	}
	_, err = identifyIndexFile(probe)
	if err = errors.Join(err, probe.Close(), os.Remove(probe.Name())); err != nil {
		return nil, err
	}
	c := &s3Cache{
		root: root, lock: lock, budget: budget, entries: make(map[v2part.Digest]*list.Element),
		pending: make(map[v2part.Digest]struct{}), wake: make(chan struct{}, 1), done: make(chan struct{}),
	}
	if err := c.restore(); err != nil {
		return nil, err
	}
	go c.saveReceipts()
	return c, nil
}

func (c *s3Cache) close(discardStartup bool) error {
	close(c.wake)
	<-c.done
	// Persist order at clean shutdown without touching data file identities
	// or writing access times on the hot frame path.
	at := time.Now().Add(-time.Duration(c.lru.Len()) * time.Millisecond)
	var err error
	for node := c.lru.Front(); node != nil; {
		next := node.Next()
		entry := node.Value.(*s3CacheEntry)
		if discardStartup && !entry.restored {
			// A failed open never exposes this cache to queries. The
			// joined receipt worker can no longer pin or publish entries.
			err = errors.Join(err, c.remove(node))
		} else {
			at = at.Add(time.Millisecond)
			err = errors.Join(err, c.root.Chtimes(entry.name+s3ReceiptSuffix, at, at))
		}
		node = next
	}
	return errors.Join(err, c.syncErr, c.lock.Release(), c.root.Close())
}

func s3CacheDigest(s *s3ReadSource, publication v2part.Digest, key string, digest v2part.Digest, offset, length int64) v2part.Digest {
	h := sha256.New()
	for _, text := range []string{s.namespace, key} {
		var n [8]byte
		binary.LittleEndian.PutUint64(n[:], uint64(len(text)))
		_, _ = h.Write(n[:])
		_, _ = io.WriteString(h, text)
	}
	_, _ = h.Write(publication[:])
	_, _ = h.Write(digest[:])
	var span [16]byte
	binary.LittleEndian.PutUint64(span[:8], uint64(offset))
	binary.LittleEndian.PutUint64(span[8:], uint64(length))
	_, _ = h.Write(span[:])
	return v2part.Digest(h.Sum(nil))
}

func (c *s3Cache) restore() error {
	files, err := os.ReadDir(c.root.Name())
	if err != nil {
		return err
	}
	type restored struct {
		entry *s3CacheEntry
		used  time.Time
	}
	data, receipts := make(map[string]os.FileInfo), make(map[string]os.FileInfo)
	for _, file := range files {
		name := file.Name()
		if strings.HasPrefix(name, ".pending-") || strings.HasPrefix(name, inventoryTemp) {
			if err := c.root.Remove(name); err != nil {
				return err
			}
			continue
		}
		base, receipt := strings.CutSuffix(name, s3ReceiptSuffix)
		if len(base) != hex.EncodedLen(sha256.Size) || base != strings.ToLower(base) {
			continue
		}
		if _, err := hex.DecodeString(base); err != nil {
			continue
		}
		info, err := file.Info()
		if err != nil {
			return err
		}
		if receipt {
			receipts[base] = info
		} else {
			data[base] = info
		}
	}
	var saved []restored
	for name, info := range data {
		receipt := receipts[name]
		if receipt == nil || !info.Mode().IsRegular() || !receipt.Mode().IsRegular() ||
			info.Size() <= 0 || info.Size() > c.budget || receipt.Size() < s3ReceiptHeader ||
			receipt.Size() > c.budget-info.Size() {
			if err := c.unlink(name); err != nil {
				return err
			}
		} else {
			var key v2part.Digest
			_, _ = hex.Decode(key[:], []byte(name))
			saved = append(saved, restored{&s3CacheEntry{name: name, key: key, bytes: info.Size() + receipt.Size(), restored: true}, receipt.ModTime()})
		}
		delete(receipts, name)
	}
	for name := range receipts {
		if err := c.unlink(name); err != nil {
			return err
		}
	}
	slices.SortFunc(saved, func(a, b restored) int {
		if cmp := a.used.Compare(b.used); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.entry.name, b.entry.name)
	})
	for _, item := range saved {
		if _, err := c.makeRoom(item.entry.bytes); err != nil {
			return err
		}
		c.entries[item.entry.key] = c.lru.PushBack(item.entry)
		c.bytes += item.entry.bytes
	}
	return nil
}

func (c *s3Cache) unlink(name string) error {
	remove := func(name string) error {
		err := c.root.Remove(name)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return errors.Join(remove(name+s3ReceiptSuffix), remove(name))
}

// makeRoom evicts the least recently used unpinned entries. An in-flight
// reader keeps its file charged and cannot be evicted until it closes.
func (c *s3Cache) makeRoom(size int64) (bool, error) {
	if size > c.budget-c.pinnedBytes-c.pendingBytes {
		return false, nil
	}
	for node := c.lru.Front(); c.bytes > c.budget-size && node != nil; {
		next := node.Next()
		if node.Value.(*s3CacheEntry).readers == 0 {
			if err := c.remove(node); err != nil {
				return false, err
			}
		}
		node = next
	}
	return c.bytes <= c.budget-size, nil
}

func (c *s3Cache) remove(node *list.Element) error {
	entry := node.Value.(*s3CacheEntry)
	if err := c.unlink(entry.name); err != nil {
		return err
	}
	if entry.queued != nil {
		c.receipts.Remove(entry.queued)
	}
	c.bytes -= entry.bytes
	c.lru.Remove(node)
	delete(c.entries, entry.key)
	return nil
}

func (c *s3Cache) open(key v2part.Digest) (*s3CacheFile, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	node := c.entries[key]
	if node == nil {
		return nil, nil
	}
	entry := node.Value.(*s3CacheEntry)
	if entry.invalid {
		return nil, nil
	}
	if entry.receipt == nil {
		if r, ok := readS3Receipt(c.root, entry.name, key); ok {
			entry.receipt = &r
		}
	}
	f, openErr := openIndexReceipt(c.root, entry.name)
	id, idErr := indexFileIdentity{}, openErr
	if openErr == nil {
		id, idErr = identifyIndexFile(f)
	}
	if idErr != nil || entry.receipt == nil || id != entry.receipt.identity ||
		id.Size != entry.bytes-s3ReceiptHeader-int64(len(entry.receipt.frames))*s3FrameRecord {
		if f != nil {
			_ = f.Close()
		}
		return nil, c.invalidate(node)
	}
	c.pin(entry)
	c.lru.MoveToBack(node)
	return &s3CacheFile{cache: c, node: node, file: f, id: id, frames: entry.receipt.frames}, nil
}

func (c *s3Cache) pin(entry *s3CacheEntry) {
	if entry.readers == 0 {
		c.pinnedBytes += entry.bytes
	}
	entry.readers++
}

func (c *s3Cache) unpin(entry *s3CacheEntry) {
	entry.readers--
	if entry.readers == 0 {
		c.pinnedBytes -= entry.bytes
	}
}

func (c *s3Cache) invalidate(node *list.Element) error {
	entry := node.Value.(*s3CacheEntry)
	entry.invalid = true
	if entry.readers == 0 {
		return c.remove(node)
	}
	return nil
}

// Check the same descriptor again before returning bytes to the caller.
func (f *s3CacheFile) release(readOK bool) (bool, error) {
	after, err := identifyIndexFile(f.file)
	closeErr := f.file.Close()
	c := f.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	entry := f.node.Value.(*s3CacheEntry)
	c.unpin(entry)
	if !readOK || err != nil || closeErr != nil || after != f.id || entry.invalid {
		return false, c.invalidate(f.node)
	}
	return true, nil
}

type s3CacheWrite struct {
	cache *s3Cache
	file  *os.File
	key   v2part.Digest
	size  int64
	bytes int64
}

func (c *s3Cache) startWrite(key v2part.Digest, size int64, frames int) (*s3CacheWrite, error) {
	overhead := int64(s3ReceiptHeader) + int64(frames)*s3FrameRecord
	if size <= 0 || overhead > c.budget || size > c.budget-overhead || frames > maxS3FrameRecords {
		return nil, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, busy := c.pending[key]; busy || c.entries[key] != nil {
		return nil, nil
	}
	bytes := size + overhead
	ok, err := c.makeRoom(bytes)
	if err != nil || !ok {
		return nil, err
	}
	f, err := os.CreateTemp(c.root.Name(), ".pending-")
	if err != nil {
		return nil, err
	}
	c.bytes += bytes
	c.pendingBytes += bytes
	c.pending[key] = struct{}{}
	return &s3CacheWrite{cache: c, key: key, file: f, bytes: bytes, size: size}, nil
}

func (w *s3CacheWrite) abort() error {
	if w == nil {
		return nil
	}
	_ = w.file.Close()
	err := os.Remove(w.file.Name())
	if errors.Is(err, os.ErrNotExist) {
		err = nil
	}
	w.cache.mu.Lock()
	defer w.cache.mu.Unlock()
	delete(w.cache.pending, w.key)
	if err == nil {
		w.cache.bytes -= w.bytes
		w.cache.pendingBytes -= w.bytes
	}
	return err
}

// Limit staging even when an endpoint supplies a bad length or range.
func (w *s3CacheWrite) Write(p []byte) (int, error) {
	if int64(len(p)) > w.size {
		return 0, io.ErrShortWrite
	}
	n, err := w.file.Write(p)
	w.size -= int64(n)
	return n, err
}

func (w *s3CacheWrite) commit(ctx context.Context, frames []s3FrameRecordData) error {
	if w == nil {
		return nil
	}
	if w.size != 0 || int64(len(frames))*s3FrameRecord+s3ReceiptHeader >= w.bytes {
		return errors.New("S3 cache staging length mismatch")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c := w.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	name := hex.EncodeToString(w.key[:])
	if err := c.root.Rename(filepath.Base(w.file.Name()), name); err != nil {
		return err
	}
	id, err := identifyIndexFile(w.file) // Rename may change ctime.
	if err != nil {
		return errors.Join(err, c.unlink(name))
	}
	if err := w.file.Close(); err != nil {
		return errors.Join(err, c.unlink(name))
	}
	receipt := s3Receipt{key: w.key, identity: id, frames: frames}
	if id.Size != w.bytes-s3ReceiptHeader-int64(len(frames))*s3FrameRecord {
		return errors.Join(errors.New("S3 cache receipt reservation mismatch"), c.unlink(name))
	}
	entry := &s3CacheEntry{name: name, key: w.key, bytes: w.bytes, receipt: &receipt}
	node := c.lru.PushBack(entry)
	c.entries[w.key] = node
	entry.queued = c.receipts.PushBack(node)
	select {
	case c.wake <- struct{}{}:
	default:
	}
	c.pendingBytes -= w.bytes
	w.bytes = 0 // The staged reservation now belongs to the entry.
	return nil
}

func (c *s3Cache) readAt(key v2part.Digest, dst []byte, offset int64) (bool, error) {
	f, err := c.open(key)
	if err != nil || f == nil {
		return false, err
	}
	_, err = f.file.ReadAt(dst, offset)
	return f.release(err == nil)
}

func (c *s3Cache) saveRange(ctx context.Context, key v2part.Digest, data []byte) (err error) {
	w, err := c.startWrite(key, int64(len(data)), 0)
	if err != nil || w == nil {
		return err
	}
	defer func() { err = errors.Join(err, w.abort()) }()
	if _, err := w.Write(data); err != nil {
		return err
	}
	return w.commit(ctx, nil)
}

// readStartupObject reuses a verified object when its receipt still matches.
// The consumer either rebuilds the query index from canonical bytes or loads
// previously computed frame locations. On a miss it must verify the whole
// object before any staged bytes become visible to another reader.
func (s *s3ReadSource) readStartupObject(ctx context.Context, cache *s3Cache, publication v2part.Digest, key string, digest v2part.Digest,
	size, limit int64, frames int, consume func(io.Reader, *s3CacheFile) ([]s3FrameRecordData, error),
) (err error) {
	var cacheKey v2part.Digest
	if cache != nil {
		cacheKey = s3CacheDigest(s, publication, key, digest, 0, 0)
		f, err := cache.open(cacheKey)
		if err != nil {
			return fmt.Errorf("open cached S3 object %q: %w", key, err)
		}
		if f != nil {
			var readErr error
			if size > 0 && size != f.id.Size || limit > 0 && f.id.Size > limit {
				readErr = errors.New("cached object length mismatch")
			} else {
				_, readErr = consume(f.file, f)
			}
			// Cancellation leaves the verified entry available to a retry.
			ok, err := f.release(readErr == nil || ctx.Err() != nil)
			if err != nil {
				return fmt.Errorf("discard cached S3 object %q: %w", key, err)
			}
			if ctx.Err() != nil || ok {
				return ctx.Err()
			}
		}
	}
	body, err := s.get(ctx, key, 0, 0, size)
	if err != nil {
		return err
	}
	var w *s3CacheWrite
	if cache != nil {
		known := size
		if known == 0 && body.length != nil && *body.length <= limit {
			known = *body.length
		}
		w, err = cache.startWrite(cacheKey, known, frames)
		if err != nil {
			return closeS3Body(body, fmt.Errorf("stage S3 object %q: %w", key, err))
		}
	}
	defer func() { err = errors.Join(err, w.abort()) }()
	var src io.Reader = body
	if w != nil {
		src = io.TeeReader(src, w)
	}
	counted := &s3CountReader{Reader: src}
	table, err := consume(counted, nil)
	if err == nil && body.length != nil && counted.bytes != uint64(*body.length) {
		err = errors.New("streamed object length differs from Content-Length")
	}
	s.startupBytesHashed.Add(counted.bytes)
	if err = closeS3Body(body, err); err != nil {
		return fmt.Errorf("%w: verify %q: %w", ErrS3Corrupt, key, err)
	}
	if err := w.commit(ctx, table); err != nil {
		return fmt.Errorf("cache S3 object %q: %w", key, err)
	}
	if reads, ok := ctx.Value(compactCoverageReadsKey{}).(*sync.Map); ok {
		reads.Store(key, body.etag)
	}
	return nil
}

type s3CountReader struct {
	io.Reader
	bytes uint64
}

func (r *s3CountReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.bytes += uint64(n)
	return n, err
}
