// Package v2dict assigns persistent local IDs to full metric names. IDs start
// at zero independently in each (placement group, virtual shard) scope.
// Each directory is one allocation history.
package v2dict

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/go-graphite/go-carbon/internal/namefp"
	"github.com/zeebo/xxh3"
)

const (
	defaultBufferBytes = 8 << 20
	maxBufferBytes     = 64 << 20
	maxKeyBytes        = math.MaxUint16
	maxLevels          = 16384
	maxScopes          = 65536
	levelTemp          = ".level.tmp"
)

// Options control admission and how immutable levels are read. BufferBytes
// bounds charged pending storage. Portable uses file reads in place of mmap.
type Options struct {
	BufferBytes int
	Portable    bool
}

// Dict has one exclusive directory owner. Its methods may be used
// concurrently. Sync commits pending IDs before a caller publishes references
// to them. Closing discards the uncommitted tail.
type Dict struct {
	mu          sync.RWMutex
	dir         string
	lock        io.Closer
	opt         Options
	levels      []*level
	next        map[string]uint32
	pending     memtable
	fingerprint func([]byte) namefp.Fingerprint
	failed      error
	readOnly    bool
	closed      bool
}

func scopeKey(group string, shard uint16) ([]byte, error) {
	if group == "" || len(group) > maxKeyBytes-4 || strings.ContainsRune(group, 0) {
		return nil, errors.New("v2dict: invalid placement group")
	}
	key := append([]byte(group), 0)
	return binary.BigEndian.AppendUint16(key, shard), nil
}

func makeKey(group string, shard uint16, name string) ([]byte, error) {
	sk, err := scopeKey(group, shard)
	if err != nil {
		return nil, err
	}
	if name == "" || len(name) > maxKeyBytes-len(sk) {
		return nil, errors.New("v2dict: invalid name length")
	}
	return append(sk, name...), nil
}

func scopeLen(key []byte) int {
	i := bytes.IndexByte(key, 0)
	if i < 1 || i+3 >= len(key) {
		return 0
	}
	return i + 3
}

func levelName(seq int) string { return fmt.Sprintf("%016x.lvl", seq) }

// Open verifies the durable sequence of levels before accepting new names.
func Open(dir string, opt Options) (*Dict, error) {
	return open(dir, opt, false)
}

// OpenReadOnly verifies the published levels of an offline dictionary. The
// caller must keep the directory and its immutable levels stable through Close.
func OpenReadOnly(dir string) (*Dict, error) {
	return open(dir, Options{}, true)
}

func open(dir string, opt Options, readOnly bool) (_ *Dict, err error) {
	if opt.BufferBytes == 0 {
		opt.BufferBytes = defaultBufferBytes
	}
	if opt.BufferBytes < 0 || opt.BufferBytes > maxBufferBytes {
		return nil, errors.New("v2dict: invalid buffer byte limit")
	}
	if !readOnly {
		if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return nil, err
		}
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, errors.New("v2dict: dictionary needs a directory")
	}
	dir, err = filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil {
		return nil, err
	}
	d := &Dict{dir: dir, opt: opt, next: make(map[string]uint32), fingerprint: namefp.Bytes, readOnly: readOnly}
	if !readOnly {
		lockPath := filepath.Join(dir, "LOCK")
		if st, err := os.Lstat(lockPath); err == nil && !st.Mode().IsRegular() {
			return nil, errors.New("v2dict: invalid lock file")
		} else if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		d.lock, err = vfs.Default.Lock(lockPath)
		if err != nil {
			return nil, err
		}
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, d.Close())
		}
	}()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		switch name := entry.Name(); name {
		case "LOCK", levelTemp:
			if !entry.Type().IsRegular() {
				return nil, errCorrupt
			}
		default:
			if len(d.levels) == maxLevels || name != levelName(len(d.levels)+1) || !entry.Type().IsRegular() {
				return nil, fmt.Errorf("v2dict: unexpected level sequence at %q", name)
			}
			l, err := openLevel(filepath.Join(dir, name), opt.Portable)
			if err != nil {
				return nil, fmt.Errorf("v2dict: open %s: %w", name, err)
			}
			d.levels = append(d.levels, l)
			for _, scope := range l.scopes {
				if d.next[scope.key] != scope.base {
					return nil, fmt.Errorf("v2dict: noncontiguous IDs in %s", name)
				}
				d.next[scope.key] = scope.base + scope.count
			}
			if len(d.next) > maxScopes {
				return nil, errors.New("v2dict: scope limit reached")
			}
		}
	}
	// A dictionary created in a new directory must survive a crash before
	// any independently published part can refer to an ID.
	if !readOnly {
		if err := syncDir(filepath.Dir(dir)); err != nil {
			return nil, err
		}
	}
	return d, nil
}

func (d *Dict) check() error {
	if d.closed || (d.lock == nil && !d.readOnly) {
		return errors.New("v2dict: closed")
	}
	return d.failed
}

func (d *Dict) lookupLevels(key []byte) (uint32, bool, error) {
	scope := key[:scopeLen(key)]
	hash := xxh3.Hash(key)
	for i := len(d.levels) - 1; i >= 0; i-- {
		l := d.levels[i]
		if !l.filter.test(hash) {
			continue
		}
		if s, ok := l.findScope(scope); ok {
			id, found, err := l.lookup(key, s)
			if found || err != nil {
				return id, found, err
			}
		}
	}
	return 0, false, nil
}

// Lookup resolves an exact name in the pending table and immutable levels.
func (d *Dict) Lookup(group string, shard uint16, name string) (uint32, bool, error) {
	key, err := makeKey(group, shard, name)
	if err != nil {
		return 0, false, err
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	if err := d.check(); err != nil {
		return 0, false, err
	}
	if id, ok := d.pending.lookup(key, d.fingerprint(key)); ok {
		return id, true, nil
	}
	return d.lookupLevels(key)
}

// LookupID resolves a committed ID to its exact name.
func (d *Dict) LookupID(group string, shard uint16, id uint32) (string, bool, error) {
	key, err := scopeKey(group, shard)
	if err != nil {
		return "", false, err
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	if err := d.check(); err != nil {
		return "", false, err
	}
	for i := len(d.levels) - 1; i >= 0; i-- {
		l := d.levels[i]
		s, ok := l.findScope(key)
		if ok && id >= s.base && id-s.base < s.count {
			name, err := l.lookupID(s, id)
			return name, err == nil, err
		}
	}
	return "", false, nil
}

// Assign keeps the existing ID or admits a new name. Reaching the buffer limit
// commits the current level before admitting the next entry.
func (d *Dict) Assign(group string, shard uint16, name string) (uint32, error) {
	key, err := makeKey(group, shard, name)
	if err != nil {
		return 0, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.check(); err != nil {
		return 0, err
	}
	if d.readOnly {
		return 0, errors.New("v2dict: read-only")
	}
	fp := d.fingerprint(key)
	if id, ok := d.pending.lookup(key, fp); ok {
		return id, nil
	}
	if id, ok, err := d.lookupLevels(key); ok || err != nil {
		return id, err
	}
	sk := key[:scopeLen(key)]
	id, seen := d.next[string(sk)]
	switch {
	case id == math.MaxUint32:
		return 0, errors.New("v2dict: scope is out of IDs")
	case !seen && len(d.next) == maxScopes:
		return 0, errors.New("v2dict: scope limit reached")
	case entryCost(key) > d.opt.BufferBytes:
		return 0, errors.New("v2dict: name exceeds the buffer byte limit")
	case len(d.levels) == maxLevels:
		return 0, errors.New("v2dict: level limit reached")
	}
	if d.pending.used+entryCost(key) > d.opt.BufferBytes {
		if err := d.sync(); err != nil {
			return 0, err
		}
		if len(d.levels) == maxLevels {
			return 0, errors.New("v2dict: level limit reached")
		}
	}
	d.next[string(sk)] = id + 1
	d.pending.append(key, fp, id)
	return id, nil
}

// Sync makes pending assignments durable in a new immutable level.
func (d *Dict) Sync() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.check(); err != nil {
		return err
	}
	if d.readOnly {
		return errors.New("v2dict: read-only")
	}
	return d.sync()
}

func (d *Dict) sync() error {
	if len(d.pending.refs) == 0 {
		return nil
	}
	d.pending.sort()
	path := filepath.Join(d.dir, levelName(len(d.levels)+1))
	if err := writeLevel(path, &d.pending); err != nil {
		d.failed = err
		return err
	}
	l, err := openLevel(path, d.opt.Portable)
	if err != nil {
		d.failed = err
		return err
	}
	d.levels = append(d.levels, l)
	d.pending = memtable{}
	return nil
}

// Close releases the directory lock and all mapped levels.
func (d *Dict) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil
	}
	var err error
	for _, l := range d.levels {
		err = errors.Join(err, l.close())
	}
	if d.lock != nil {
		err = errors.Join(err, d.lock.Close())
	}
	d.closed = true
	d.lock, d.levels, d.next, d.pending = nil, nil, nil, memtable{}
	return err
}

func syncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}
