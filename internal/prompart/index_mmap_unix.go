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

func identifyIndexFile(f *os.File) (indexFileIdentity, error) {
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return indexFileIdentity{}, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return indexFileIdentity{}, errIndexImage
	}
	return indexFileIdentity{
		Device: uint64(st.Dev), Inode: uint64(st.Ino), Size: st.Size,
		Mtime: st.Mtim.Nano(), Ctime: st.Ctim.Nano(),
	}, nil
}

func openIndexReceipt(root *os.Root, name string) (*os.File, error) {
	return root.OpenFile(name, os.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW, 0)
}
