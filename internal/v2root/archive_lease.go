package v2root

import (
	"errors"
	"os"
	"syscall"
)

// RetirementDirectory contains journals for explicit offline source retirement.
const RetirementDirectory = "retirements"

// ArchiveLease takes a lease on an immutable archive directory. A directory
// rename does not invalidate a reader's lease or rooted file handles. GC must
// hold the exclusive lease before removing entries from the detached archive.
func ArchiveLease(root *os.Root, exclusive bool) (*os.File, error) {
	file, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	mode := syscall.LOCK_SH
	if exclusive {
		mode = syscall.LOCK_EX | syscall.LOCK_NB
	}
	if err := syscall.Flock(int(file.Fd()), mode); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return file, nil
}
