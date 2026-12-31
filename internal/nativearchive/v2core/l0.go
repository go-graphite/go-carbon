package v2core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const (
	l0Directory       = "l0"
	l0StageFile       = ".segment-stage"
	maxL0Segments     = 128
	maxL0Rows         = 1 << 18
	maxL0Bytes        = 32 << 20
	maxL0ViewBytes    = 64 << 20
	maxL0SegmentBytes = 8 << 20
)

var errL0Limit = errors.New("native L0 limit reached")

type l0Segment struct {
	Digest string
	Bytes  int64
	Rows   int
	Folded []int `json:",omitempty"` // segment-local scope ordinals
	image  []byte
	scopes []v2part.Scope
}

// L0Stats describes committed L0 files before duplicate resolution.
type L0Stats struct {
	Segments int
	Rows     int
	Bytes    int64
}

func (st *L0Stats) add(s l0Segment, rowLimit int) error {
	if s.Rows <= 0 || s.Bytes <= 0 || s.Bytes > maxL0SegmentBytes {
		return errL0Corrupt
	}
	if st.Segments == maxL0Segments || s.Rows > rowLimit-st.Rows || s.Bytes > maxL0Bytes-st.Bytes {
		return errL0Limit
	}
	st.Segments++
	st.Rows += s.Rows
	st.Bytes += s.Bytes
	return nil
}

func l0Digest(image []byte) string {
	digest := sha256.Sum256(image)
	return hex.EncodeToString(digest[:])
}

func isL0Digest(name string) bool {
	b, err := hex.DecodeString(name)
	return err == nil && len(b) == sha256.Size && hex.EncodeToString(b) == name
}

func (e *Engine) loadL0(ctx context.Context, root *os.Root, owner string) error {
	e.pending = make(pendingView)
	dir := filepath.Join(owner, l0Directory)
	info, err := root.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s must be a directory", dir)
	}
	seen := make(map[string]bool)
	for i := range e.meta.Pending {
		if err := ctx.Err(); err != nil {
			return err
		}
		s := &e.meta.Pending[i]
		if !isL0Digest(s.Digest) || seen[s.Digest] {
			return errL0Corrupt
		}
		seen[s.Digest] = true
		if err := e.l0Stats.add(*s, e.l0RowLimit()); err != nil {
			return err
		}
		image, err := readFile(root, filepath.Join(dir, s.Digest+".run"), s.Bytes)
		if err != nil {
			return err
		}
		if int64(len(image)) != s.Bytes || l0Digest(image) != s.Digest {
			return fmt.Errorf("segment %s: %w", s.Digest, errL0Corrupt)
		}
		if len(s.Folded) > s.Rows || len(s.Folded) > 0 && e.meta.Version != maintenanceCatalogVersion {
			return errL0Corrupt
		}
		for j, ordinal := range s.Folded {
			if ordinal < 0 || j > 0 && ordinal <= s.Folded[j-1] {
				return errL0Corrupt
			}
		}
		if err := e.decodeL0(ctx, image, s); err != nil {
			return fmt.Errorf("segment %s: %w", s.Digest, err)
		}
		s.image = image
		e.files[filepath.Join(dir, s.Digest+".run")] = struct{}{}
	}
	return nil
}

// l0FS lets recovery tests fail a real file operation without a full disk or
// permission-dependent fixtures. Production calls use the scoped owner root.
type l0FS interface {
	Open(string) (*os.File, error)
	Create(string) (l0WriteFile, error)
	Rename(string, string) error
	Remove(string) error
}

type l0WriteFile interface {
	io.WriteCloser
	Sync() error
}

type ownerL0FS struct{ *os.Root }

func (fs ownerL0FS) Create(name string) (l0WriteFile, error) {
	return fs.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
}

type l0Step uint8

const (
	l0Written l0Step = iota + 1
	l0Synced
	l0Renamed
	l0DirectorySynced
	l0CatalogPrepared
	l0Committed
)

func l0Reached(observe func(l0Step), step l0Step) {
	if observe != nil {
		observe(step)
	}
}

func makeL0Directory(root *os.Root, owner string) (string, error) {
	dir := filepath.Join(owner, l0Directory)
	if err := root.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return "", err
	}
	info, err := root.Lstat(dir)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%s must be a directory", dir)
	}
	if err := syncL0Dir(ownerL0FS{root}, owner); err != nil {
		return "", err
	}
	return dir, nil
}

func syncL0Dir(fs l0FS, dir string) error {
	f, err := fs.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// Discard only staging files and complete-but-unpublished segments. In case
// of an ambiguous previous commit, the reopened catalog decides what to keep.
func cleanL0(root *os.Root, dir string, live []l0Segment, retired map[retiredFile]int64) (err error) {
	files, err := root.Open(dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, files.Close()) }()
	keep := make(map[string]bool, len(live))
	for _, s := range live {
		keep[s.Digest+".run"] = true
	}
	for file := range retired {
		if file.kind == retiredSegment {
			keep[file.digest+".run"] = true
		}
	}
	for {
		entries, err := files.ReadDir(32)
		for _, ent := range entries {
			name := ent.Name()
			if keep[name] {
				continue
			}
			digest, run := strings.CutSuffix(name, ".run")
			if !ent.Type().IsRegular() || (name != l0StageFile && (!run || !isL0Digest(digest))) {
				return fmt.Errorf("unexpected native L0 entry %q", name)
			}
			if err := root.Remove(filepath.Join(dir, name)); err != nil {
				return err
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func writeL0(fs l0FS, dir string, s l0Segment, observe func(l0Step)) (err error) {
	tmp := filepath.Join(dir, l0StageFile)
	f, err := fs.Create(tmp)
	if err != nil {
		return err
	}
	uncommitted := tmp
	defer func() {
		if err != nil {
			removeErr := fs.Remove(uncommitted)
			if !errors.Is(removeErr, os.ErrNotExist) {
				err = errors.Join(err, removeErr)
			}
		}
	}()
	n, err := f.Write(s.image)
	if err == nil && n != len(s.image) {
		err = io.ErrShortWrite
	}
	if err == nil {
		l0Reached(observe, l0Written)
		err = f.Sync()
	}
	if err == nil {
		l0Reached(observe, l0Synced)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	dest := filepath.Join(dir, s.Digest+".run")
	if err := fs.Rename(tmp, dest); err != nil {
		return err
	}
	uncommitted = dest
	l0Reached(observe, l0Renamed)
	if err := syncL0Dir(fs, dir); err != nil {
		return err
	}
	l0Reached(observe, l0DirectorySynced)
	return nil
}

func (e *Engine) l0RowLimit() int {
	// The packed keys retain the group prefix. Charge that prefix per row
	// in addition to the fixed key, value and index overhead.
	return min(maxL0Rows, maxL0ViewBytes/(128+len(e.packed.header.Group)))
}

func copyL0(ctx context.Context, stage string, source *os.Root, view *ownerView) (err error) {
	root, err := os.OpenRoot(stage)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	dir, err := makeL0Directory(root, ".")
	if err != nil {
		return err
	}
	for _, s := range view.meta.Pending {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.image == nil {
			image, err := readFile(source, filepath.Join(view.catalogOwner, l0Directory, s.Digest+".run"), s.Bytes)
			if err != nil {
				return err
			}
			if l0Digest(image) != s.Digest {
				return errL0Corrupt
			}
			s.image = image
		}
		if err := writeL0(ownerL0FS{root}, dir, s, nil); err != nil {
			return err
		}
	}
	return nil
}
