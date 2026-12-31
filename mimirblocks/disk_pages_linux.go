package mimirblocks

import (
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

func statDiskPage(dir *os.File, name string, page *savedDiskPage) error {
	var stat unix.Stat_t
	if err := unix.Fstatat(int(dir.Fd()), name, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return &os.PathError{Op: "lstat", Path: filepath.Join(dir.Name(), name), Err: err}
	}
	if stat.Mode&unix.S_IFMT == unix.S_IFREG {
		page.size = stat.Size
		page.modSec = int64(stat.Mtim.Sec)
		page.modNsec = int32(stat.Mtim.Nsec)
	}
	return nil
}
