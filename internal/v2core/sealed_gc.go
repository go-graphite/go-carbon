package v2core

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/cockroachdb/pebble"
)

// Retirement bindings are committed with the replacement inventory. A zero
// deadline is a permanent replay receipt for a run whose file is gone.
var retiredPrefix = []byte{255, 'V', '2', 'G', 0}

const (
	retiredPart byte = iota + 1
	retiredSegment
	retiredRollup
)

type retiredFile struct {
	kind   byte
	digest string
}

func (f retiredFile) path() string {
	if f.kind == retiredSegment {
		return filepath.Join(firstOwner, l0Directory, f.digest+".run")
	}
	if f.kind == retiredRollup {
		return filepath.Join(rollupDir, f.digest+".sst")
	}
	return filepath.Join(firstOwner, "parts", f.digest+".sst")
}

func (f retiredFile) key() []byte {
	key := append(bytes.Clone(retiredPrefix), f.kind)
	// All constructors use verified SHA-256 digests.
	digest, _ := hex.DecodeString(f.digest)
	return append(key, digest...)
}

func (f retiredFile) record(batch *pebble.Batch, deadline int64) error {
	return batch.Set(f.key(), binary.BigEndian.AppendUint64(nil, uint64(deadline)), nil)
}

func (e *Engine) loadRetirement(db *pebble.DB) (err error) {
	it, err := db.NewIter(&pebble.IterOptions{LowerBound: retiredPrefix, UpperBound: []byte{255, 'V', '2', 'G', 1}})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	e.retired = make(map[retiredFile]int64)
	e.applied = make(map[string]struct{})
	for valid := it.First(); valid; valid = it.Next() {
		k := it.Key()[len(retiredPrefix):]
		v, err := it.ValueAndErr()
		if err != nil {
			return err
		}
		if len(k) != 33 || (k[0] != retiredPart && k[0] != retiredSegment && k[0] != retiredRollup) || len(v) != 8 {
			return errors.New("invalid native retirement binding")
		}
		f := retiredFile{k[0], hex.EncodeToString(k[1:])}
		deadline := int64(binary.BigEndian.Uint64(v))
		if deadline < 0 || deadline == 0 && f.kind != retiredSegment {
			return errors.New("invalid native retirement deadline")
		}
		if f.kind == retiredSegment {
			e.applied[f.digest] = struct{}{}
		}
		if deadline != 0 {
			e.retired[f] = deadline
		}
	}
	return it.Error()
}

func (e *Engine) pinned(path string) bool {
	for view := range e.snapshots {
		if _, ok := view.files[path]; ok {
			return true
		}
	}
	return false
}

func (e *Engine) collectRetired(ctx context.Context, db *pebble.DB, opts maintenanceOptions, stats *MaintenanceStats) (err error) {
	for pin, path := range e.obsolete {
		if !e.pinned(path) {
			delete(e.obsolete, pin)
			if err := pin.Close(); err != nil {
				return err
			}
		}
	}
	if len(e.retired) == 0 {
		return nil
	}
	batch := db.NewBatch()
	defer func() { err = errors.Join(err, batch.Close()) }()
	now := opts.now().UnixNano()
	dirs := make(map[string]bool)
	var collected []retiredFile
	for file, deadline := range e.retired {
		if err := ctx.Err(); err != nil {
			return err
		}
		path := file.path()
		if _, active := e.files[path]; active {
			return fmt.Errorf("active file has a retirement record: %s", path)
		}
		if now < deadline || e.pinned(path) {
			continue
		}
		st, err := e.root.Lstat(path)
		switch {
		case errors.Is(err, os.ErrNotExist):
			// A previous cleanup can have unlinked it before clearing the
			// record. Sync the directory even in this case.
		case err != nil:
			return err
		case !st.Mode().IsRegular():
			return fmt.Errorf("retired file is not regular: %s", path)
		default:
			if err := opts.reach(beforeRetiredUnlink); err != nil {
				return err
			}
			if err := e.root.Remove(path); err != nil {
				return err
			}
			stats.RemovedFiles++
			stats.RemovedBytes += uint64(st.Size())
			if err := opts.reach(afterRetiredUnlink); err != nil {
				return err
			}
		}
		dirs[filepath.Dir(path)] = true
		collected = append(collected, file)
		if file.kind == retiredSegment {
			err = file.record(batch, 0)
		} else {
			err = batch.Delete(file.key(), nil)
		}
		if err != nil {
			return err
		}
	}
	if len(collected) == 0 {
		stats.DeferredFiles = len(e.retired)
		return nil
	}
	for dir := range dirs {
		if err := syncL0Dir(ownerL0FS{e.root}, dir); err != nil {
			return err
		}
	}
	if err := opts.reach(beforeRetirementClear); err != nil {
		return err
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		e.reopenRequired = true
		return err
	}
	for _, file := range collected {
		delete(e.retired, file)
	}
	stats.DeferredFiles = len(e.retired)
	return nil
}

func retirementDeadline(now time.Time, keep time.Duration) (int64, error) {
	until := now.Add(keep)
	deadline := until.UnixNano()
	if deadline <= 0 || !time.Unix(0, deadline).Equal(until) {
		return 0, errors.New("native retirement time is outside the supported range")
	}
	return deadline, nil
}
