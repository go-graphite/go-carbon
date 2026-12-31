//go:build linux || darwin

package prompart

import (
	"os"

	"golang.org/x/sys/unix"
)

func dropSourceIndexPages(raw []byte) {
	// This is an optional residency hint for an immutable file mapping.
	_ = unix.Madvise(raw, unix.MADV_DONTNEED)
}

// The TSDB reader holds one file descriptor per segment. Keep a shared chunk
// reader when opening it for each active part would leave too few descriptors.
func batchChunkReadersFit(dir string) bool {
	var limit unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &limit); err != nil {
		return false
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	const descriptorsPerWorker = 16 // Reserve an allowance for part files and process I/O.
	return uint64(len(entries))+descriptorsPerWorker <= limit.Cur/maxBatchWorkers
}
