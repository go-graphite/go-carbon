package v2core

import (
	"context"
	"errors"
	"os"
	"syscall"

	"github.com/go-graphite/go-carbon/internal/v2root"
)

// OpenRetirableReadOnly pins a sealed Graphite read publication and returns a
// separate lease on its archive directory. It only holds the owner lock
// during opening, allowing a move to detach the publication while requests
// continue against the pinned view. Close the engine before closing the lease.
func OpenRetirableReadOnly(ctx context.Context, path string) (_ *Engine, _ *os.File, err error) {
	owner, err := OpenReadOnly(ctx, path)
	if err != nil {
		return nil, nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, owner.Close())
		}
	}()
	if owner.packed == nil || owner.catalogOwner != v2root.NativeCatalogDir || owner.l0Stats.Segments != 0 {
		return nil, nil, errors.New("retirable Graphite source must be a sealed packed archive")
	}
	for _, marker := range []string{"restart.json", "moves/current"} {
		if _, err := owner.root.Lstat(marker); !errors.Is(err, os.ErrNotExist) {
			return nil, nil, errors.Join(errors.New("retirable source cannot have live writes or incoming adoption"), err)
		}
	}
	dir, err := owner.root.OpenRoot(owner.catalogOwner)
	if err != nil {
		return nil, nil, err
	}
	defer dir.Close()
	lease, err := v2root.ArchiveLease(dir, false)
	if err != nil {
		return nil, nil, err
	}
	if err := syscall.Flock(int(owner.lock.Fd()), syscall.LOCK_UN); err != nil {
		return nil, nil, errors.Join(err, lease.Close())
	}
	return owner, lease, nil
}
