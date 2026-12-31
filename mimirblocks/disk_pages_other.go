//go:build !linux

package mimirblocks

import (
	"os"
	"path/filepath"
)

func statDiskPage(dir *os.File, name string, page *savedDiskPage) error {
	info, err := os.Lstat(filepath.Join(dir.Name(), name))
	if err != nil {
		return err
	}
	if info.Mode().IsRegular() {
		page.size = info.Size()
		at := info.ModTime()
		page.modSec = at.Unix()
		page.modNsec = int32(at.Nanosecond())
	}
	return nil
}
