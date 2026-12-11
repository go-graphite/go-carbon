//go:build !linux

package inputlog

import (
	"os"

	"github.com/go-graphite/go-carbon/internal/filesync"
)

func preallocate(f *os.File, size int64) error { return f.Truncate(size) }

func datasync(f *os.File) error { return filesync.File(f) }

func dropCache(*os.File, int64, int64) {}
