package v2daemon

import (
	"context"
	"crypto/sha256"
	"errors"
	"hash"
	"io"
	"os"
	"sync/atomic"
	"time"

	"github.com/go-graphite/go-carbon/internal/filestamp"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"golang.org/x/sync/errgroup"
)

const (
	moveSyncWindow = 1 << 20
	moveScanAhead  = 8 * moveSyncWindow
)

// A streamed file has a synced trailer for Pebble's random metadata reads
// and an advancing synced prefix for the forward compaction iterator. Hash
// the actual read windows once, in file order. Even bytes skipped by the
// iterator go through the same stream before the checksum is accepted.
type streamedMoveFile struct {
	*os.File
	ctx      context.Context
	end      int64
	tail     []byte
	synced   atomic.Int64
	changed  chan struct{}
	consumed atomic.Int64
	space    chan struct{}
	stamp    chan filestamp.Stamp

	digest hash.Hash
	window []byte
	next   int64
}

// The scan holds the descriptor through its final identity check.
func (*streamedMoveFile) Close() error { return nil }

func (f *streamedMoveFile) advance(n int64) {
	f.synced.Store(n)
	select {
	case f.changed <- struct{}{}:
	default:
	}
}

// Backpressure bounds the lead of a fast upload over its scanner.
func (f *streamedMoveFile) waitForWindow(end int64) error {
	for end > f.consumed.Load()+moveScanAhead {
		select {
		case <-f.space:
		case <-f.ctx.Done():
			return f.ctx.Err()
		}
	}
	return nil
}

func (f *streamedMoveFile) readWindow() error {
	for f.synced.Load() <= f.next {
		select {
		case <-f.changed:
		case <-f.ctx.Done():
			return f.ctx.Err()
		}
	}
	n := min(int64(cap(f.window)), f.synced.Load()-f.next)
	f.window = f.window[:n]
	if _, err := f.File.ReadAt(f.window, f.next); err != nil {
		return err
	}
	_, _ = f.digest.Write(f.window)
	prev := f.next
	f.next += n
	if prev/moveSyncWindow != f.next/moveSyncWindow {
		f.consumed.Store(f.next)
		select {
		case f.space <- struct{}{}:
		default:
		}
	}
	return nil
}

func (f *streamedMoveFile) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || off > f.end+int64(len(f.tail))-int64(len(p)) {
		return 0, io.ErrUnexpectedEOF
	}
	var n int
	for len(p) > 0 && off < f.end {
		start := f.next - int64(len(f.window))
		if off < start {
			return n, errors.New("move SST data blocks must be read in order")
		}
		if off >= f.next {
			if err := f.readWindow(); err != nil {
				return n, err
			}
			continue
		}
		k := copy(p, f.window[off-start:])
		p, off, n = p[k:], off+int64(k), n+k
	}
	if len(p) > 0 {
		n += copy(p, f.tail[off-f.end:])
	}
	return n, nil
}

func (f *streamedMoveFile) check(path string, sum v2part.Digest) error {
	for f.next < f.end {
		if err := f.readWindow(); err != nil {
			return err
		}
	}
	_, _ = f.digest.Write(f.tail)
	var got v2part.Digest
	f.digest.Sum(got[:0])
	if got != sum {
		return errors.New("move part checksum or size mismatch")
	}
	select {
	case stamp := <-f.stamp:
		if err := stamp.CheckReadOnly(f.File); err != nil {
			return err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		current, err := filestamp.FromInfo(info)
		if err != nil || current != stamp || info.Mode().Perm()&0222 != 0 {
			return errors.New("received move file changed since checksum")
		}
		return nil
	case <-f.ctx.Done():
		return f.ctx.Err()
	}
}

func (a *MoveAdmin) scanStreamedMoveFile(ctx context.Context, part v2core.MovePart, file *streamedMoveFile) (int64, error) {
	select {
	case a.coverageScans <- struct{}{}:
		defer func() { <-a.coverageScans }()
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	started := time.Now()
	err := v2core.VerifyCoverageMovePartFrom(ctx, part, file)
	if err == nil {
		err = file.check(part.Path, part.Descriptor.SHA256)
	}
	return time.Since(started).Nanoseconds(), err
}

func (a *MoveAdmin) receiveStreamedMoveFile(ctx context.Context, scans *errgroup.Group, validationNanos *atomic.Int64, part v2core.MovePart, body io.Reader, tail, scratch []byte) (stamp filestamp.Stamp, err error) {
	stage := part.Path + ".partial"
	if err := os.Remove(stage); err != nil && !errors.Is(err, os.ErrNotExist) {
		return stamp, err
	}
	out, err := os.OpenFile(stage, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0400)
	if err != nil {
		return stamp, err
	}
	defer func() {
		err = errors.Join(err, out.Close())
		if err != nil {
			_ = os.Remove(stage)
		}
	}()
	end := int64(part.Descriptor.Bytes) - int64(len(tail))
	if _, err := out.WriteAt(tail, end); err != nil {
		return stamp, err
	}
	if err := out.Sync(); err != nil {
		return stamp, err
	}
	a.boundary("move-sst-tail-synced")
	in, err := os.Open(stage)
	if err != nil {
		return stamp, err
	}
	if _, err := in.ReadAt(tail, end); err != nil {
		return stamp, errors.Join(err, in.Close())
	}
	file := &streamedMoveFile{
		File: in, ctx: ctx, end: end, tail: tail, digest: sha256.New(),
		changed: make(chan struct{}, 1), space: make(chan struct{}, 1), stamp: make(chan filestamp.Stamp, 1),
		window: make([]byte, 0, 128<<10),
	}
	scans.Go(func() error {
		nanos, err := a.scanStreamedMoveFile(ctx, part, file)
		validationNanos.Add(nanos)
		return errors.Join(err, in.Close())
	})
	for n := int64(0); n < end; {
		if err := ctx.Err(); err != nil {
			return stamp, err
		}
		chunk := scratch[:min(int64(len(scratch)), end-n)]
		if err := file.waitForWindow(n + int64(len(chunk))); err != nil {
			return stamp, err
		}
		if _, err := io.ReadFull(body, chunk); err != nil {
			return stamp, errors.Join(errors.New("move part checksum or size mismatch"), err)
		}
		if _, err := out.Write(chunk); err != nil {
			return stamp, err
		}
		if err := out.Sync(); err != nil {
			return stamp, err
		}
		n += int64(len(chunk))
		if n < end {
			file.advance(n)
		}
	}
	if err := os.Rename(stage, part.Path); err != nil {
		return stamp, err
	}
	info, err := out.Stat()
	if err != nil {
		return stamp, err
	}
	stamp, err = filestamp.FromInfo(info)
	if err != nil {
		return stamp, err
	}
	if stamp.Size != int64(part.Descriptor.Bytes) {
		return stamp, errors.New("received move file changed since checksum")
	}
	a.boundary("move-sst-file-synced")
	file.stamp <- stamp
	file.advance(end)
	return stamp, nil
}
