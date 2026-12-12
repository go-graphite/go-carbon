//go:build linux && cgo

package v2part

import (
	"errors"
	"io"
	"math"

	"github.com/cockroachdb/pebble/sstable"
	"golang.org/x/sys/unix"
)

const mmapDense = true

type mappedPart struct {
	partFile
	data []byte
}

func openMappedPart(f partFile, size uint64) (sstable.ReadableFile, error) {
	if size == 0 || size > math.MaxInt {
		return nil, errors.New("part size cannot be memory mapped")
	}
	data, err := unix.Mmap(int(f.Fd()), 0, int(size), unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, err
	}
	return &mappedPart{partFile: f, data: data}, nil
}

func (f *mappedPart) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || off > int64(len(f.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.data[int(off):])
	if n != len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *mappedPart) Close() error {
	return errors.Join(unix.Munmap(f.data), f.partFile.Close())
}
