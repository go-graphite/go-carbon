package mimirblocks

import (
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

const diskPageDirectory = "mimirblocks-pages-v1"
const diskPageChecksum = 4

// The cache owns this versioned directory for the lifetime of the mount.
// The LRU charges each page's file, including its checksum and block padding.
type diskPages struct {
	mu       sync.Mutex
	written  *sync.Cond
	dir      string
	lock     fileutil.Releaser
	refs     atomic.Int64
	entries  map[[sha256.Size]byte]*list.Element
	writing  map[[sha256.Size]byte]bool
	lru      list.List
	bytes    int64
	reserved int64
	limit    int64
}

type diskPage struct {
	id   [sha256.Size]byte
	size int64
}

func diskPageCost(size int64) int64 { return (size + 4095) &^ 4095 }

func openDiskPages(dir string, budget int64, blocks int) (_ *diskPages, err error) {
	dir = filepath.Join(dir, diskPageDirectory)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, fmt.Errorf("S3 disk page cache requires a private directory: %s", dir)
	}
	lock, _, err := fileutil.Flock(filepath.Join(dir, "lock"))
	if err != nil {
		return nil, fmt.Errorf("lock S3 disk page cache: %w", err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, lock.Release())
		}
	}()
	c := &diskPages{
		dir:     dir,
		lock:    lock,
		limit:   budget,
		entries: make(map[[sha256.Size]byte]*list.Element),
		writing: make(map[[sha256.Size]byte]bool),
	}
	c.written = sync.NewCond(&c.mu)
	c.refs.Store(int64(blocks))
	if err := c.restore(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *diskPages) restore() error {
	files, err := os.ReadDir(c.dir)
	if err != nil {
		return err
	}
	type savedPage struct {
		page diskPage
		at   time.Time
	}
	var saved []savedPage
	for _, file := range files {
		name := file.Name()
		var id [sha256.Size]byte
		if strings.HasPrefix(name, ".header-tmp-") {
			if err := os.Remove(filepath.Join(c.dir, name)); err != nil {
				return err
			}
			continue
		}
		if len(name) != hex.EncodedLen(len(id)) {
			continue
		}
		if _, err := hex.Decode(id[:], []byte(name)); err != nil || name != hex.EncodeToString(id[:]) {
			continue
		}
		info, err := file.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() <= diskPageChecksum ||
			info.Size() > pageBytes+diskPageChecksum || diskPageCost(info.Size()) > c.limit {
			if err := os.Remove(filepath.Join(c.dir, name)); err != nil {
				return err
			}
			continue
		}
		saved = append(saved, savedPage{diskPage{id, info.Size()}, info.ModTime()})
	}
	// Within a process use access order. Across restarts restore write order.
	slices.SortStableFunc(saved, func(a, b savedPage) int { return a.at.Compare(b.at) })
	for _, entry := range saved {
		c.add(entry.page)
	}
	return c.makeRoom(0)
}

func (c *diskPages) release() error {
	if c.refs.Add(-1) == 0 {
		return c.lock.Release()
	}
	return nil
}

func (c *diskPages) add(page diskPage) {
	c.entries[page.id] = c.lru.PushFront(page)
	c.bytes += diskPageCost(page.size)
}

func (c *diskPages) name(id [sha256.Size]byte) string {
	return filepath.Join(c.dir, hex.EncodeToString(id[:]))
}

func (c *diskPages) remove(elem *list.Element) error {
	page := elem.Value.(diskPage)
	if err := os.Remove(c.name(page.id)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	c.bytes -= diskPageCost(page.size)
	delete(c.entries, page.id)
	c.lru.Remove(elem)
	return nil
}

func (c *diskPages) makeRoom(size int64) error {
	for c.bytes > c.limit-size {
		if err := c.remove(c.lru.Back()); err != nil {
			return err
		}
	}
	return nil
}

func diskPageCRC(id [sha256.Size]byte, data []byte) uint32 {
	return crc32.Update(crc32.Checksum(id[:], crcTable), crcTable, data)
}

func (c *diskPages) contains(id [sha256.Size]byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.entries[id] != nil
}

func (c *diskPages) read(id [sha256.Size]byte, size int64) []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	elem := c.entries[id]
	if elem == nil {
		return nil
	}
	page := elem.Value.(diskPage)
	if page.size == size+diskPageChecksum {
		if f, err := os.Open(c.name(id)); err == nil {
			var sum [diskPageChecksum]byte
			data := make([]byte, int(size))
			_, sumErr := io.ReadFull(f, sum[:])
			_, dataErr := io.ReadFull(f, data)
			var extra [1]byte
			_, endErr := f.Read(extra[:])
			_ = f.Close()
			if sumErr == nil && dataErr == nil && endErr == io.EOF &&
				binary.BigEndian.Uint32(sum[:]) == diskPageCRC(id, data) {
				c.lru.MoveToFront(elem)
				return data
			}
		}
	}
	// An invalid cache entry is a miss. Keep it charged if unlink fails.
	_ = c.remove(elem)
	return nil
}

func (c *diskPages) write(id [sha256.Size]byte, data []byte) {
	size := int64(len(data)) + diskPageChecksum
	cost := diskPageCost(size)
	if cost > c.limit {
		return
	}
	c.mu.Lock()
	for c.writing[id] || c.reserved > c.limit-cost {
		c.written.Wait()
	}
	if c.entries[id] != nil || c.makeRoom(cost+c.reserved) != nil {
		c.mu.Unlock()
		return
	}
	c.writing[id] = true
	c.reserved += cost
	c.mu.Unlock()

	err := writeDiskPage(c.name(id), id, data)

	c.mu.Lock()
	c.reserved -= cost
	delete(c.writing, id)
	if err == nil {
		c.add(diskPage{id, size})
	}
	c.written.Broadcast()
	c.mu.Unlock()
}

func writeDiskPage(name string, id [sha256.Size]byte, data []byte) error {
	// The mount owns the directory exclusively and only publishes complete
	// writes to live readers. After a crash, reads reject incomplete files
	// by length and checksum, so cache pages can skip the temporary rename.
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	var sum [diskPageChecksum]byte
	binary.BigEndian.PutUint32(sum[:], diskPageCRC(id, data))
	_, sumErr := f.Write(sum[:])
	_, bodyErr := f.Write(data)
	if err := errors.Join(sumErr, bodyErr, f.Close()); err != nil {
		return errors.Join(err, os.Remove(name))
	}
	return nil
}
