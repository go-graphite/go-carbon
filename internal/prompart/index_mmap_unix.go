//go:build linux || darwin

package prompart

import (
	"errors"
	"math"
	"os"

	"golang.org/x/sys/unix"
)

func mapIndexFile(root *os.Root, name string) (_ *os.File, _ []byte, _ func() error, err error) {
	f, err := root.OpenFile(name, os.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, nil, nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, f.Close())
		}
	}()
	info, err := f.Stat()
	if err != nil {
		return nil, nil, nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0222 != 0 ||
		info.Size() < int64(indexImageHeader+imageDirectorySize) || info.Size() > math.MaxInt {
		return nil, nil, nil, errIndexImage
	}
	raw, err := unix.Mmap(int(f.Fd()), 0, int(info.Size()), unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, nil, nil, err
	}
	return f, raw, func() error { return unix.Munmap(raw) }, nil
}
