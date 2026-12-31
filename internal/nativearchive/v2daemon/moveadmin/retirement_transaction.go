package moveadmin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"syscall"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2placement"
	"github.com/go-graphite/go-carbon/internal/v2root"
)

func runRetirement(ctx context.Context, source *os.Root, action string, want retirementRecord,
	rollback *v2placement.Document, handback []v2placement.Activation, pinRollback func() error, boundary func(moveBoundary) error) (RetirementProgress, error) {
	prepare := action == "prepare"
	if !validRetirementFiles(want.Files) {
		return RetirementProgress{}, errors.New("retirement requires a verified file inventory")
	}
	retirements, err := openMoveDir(source, retirementDirectory, prepare)
	if err != nil {
		return RetirementProgress{}, err
	}
	defer retirements.Close()
	journal, err := openMoveDir(retirements, want.ID, prepare)
	if err != nil {
		return RetirementProgress{}, err
	}
	defer journal.Close()
	parent, err := openRetirementParent(source, want.Path)
	if err != nil {
		return RetirementProgress{}, err
	}
	defer parent.Close()
	transaction := retirementTransaction{source, parent, journal, func(step moveBoundary) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if boundary != nil {
			return boundary(step)
		}
		return nil
	}}
	record, err := readRetirement(journal, want.ID)
	if errors.Is(err, os.ErrNotExist) && prepare {
		return transaction.prepare(ctx, want)
	}
	if err != nil {
		return RetirementProgress{}, err
	}
	if record.Source != want.Source || record.Path != want.Path || record.IntentSHA != want.IntentSHA ||
		record.PlacementSHA != want.PlacementSHA {
		return RetirementProgress{}, errors.New("retirement is pinned to different source or placement")
	}
	switch action {
	case "prepare":
		return transaction.progress(record)
	case "commit":
		return transaction.detach(ctx, record)
	case "purge":
		return transaction.purge(ctx, record)
	case "rollback":
		return transaction.restore(ctx, record, rollback, handback, pinRollback)
	default:
		return RetirementProgress{}, errors.New("unknown retirement phase")
	}
}

type retirementTransaction struct {
	source, parent, journal *os.Root
	reach                   func(moveBoundary) error
}

func (t retirementTransaction) prepare(ctx context.Context, record retirementRecord) (RetirementProgress, error) {
	archive, err := openMoveDir(t.source, record.Path, false)
	if err != nil {
		return RetirementProgress{}, err
	}
	defer archive.Close()
	record.Files, err = inspectRetirementFiles(ctx, archive, record.Files, record.Path == v2root.NativeCatalogDir, true, false)
	if err != nil {
		return RetirementProgress{}, err
	}
	if err := t.save(record, "prepared"); err != nil {
		return RetirementProgress{}, err
	}
	return t.progress(record)
}

func (t retirementTransaction) detach(ctx context.Context, record retirementRecord) (RetirementProgress, error) {
	if record.Phase != "prepared" {
		return RetirementProgress{}, fmt.Errorf("cannot detach retirement in state %s", record.Phase)
	}
	active, err := directoryPresent(t.source, record.Path)
	if err != nil {
		return RetirementProgress{}, err
	}
	detached, err := directoryPresent(t.journal, "data")
	if err != nil || active == detached {
		return RetirementProgress{}, errors.Join(errors.New("ambiguous retirement inventory"), err)
	}
	if active {
		if err := verifyRetirementFiles(ctx, t.source, record.Path, record.Files); err != nil {
			return RetirementProgress{}, err
		}
		if err := t.rename(record.Path, "data", false); err != nil {
			return RetirementProgress{}, err
		}
	}
	if err := t.syncRename(); err != nil {
		return RetirementProgress{}, err
	}
	if err := t.reach("detach-synced"); err != nil {
		return RetirementProgress{}, err
	}
	return t.progress(record)
}

func (t retirementTransaction) restore(ctx context.Context, record retirementRecord, placement *v2placement.Document, activations []v2placement.Activation, pinRollback func() error) (RetirementProgress, error) {
	if placement == nil || record.Phase == "purged" {
		return RetirementProgress{}, errors.New("rollback requires intact data and verified handback")
	}
	sum := adoptionDigest(activations)
	if record.Rollback != nil && (record.Rollback.Digest() != placement.Digest() || record.HandbackSHA != sum) {
		return RetirementProgress{}, errors.New("rollback placement or receipts changed")
	}
	if record.Phase == "rolled-back" {
		return t.progress(record)
	}
	active, err := directoryPresent(t.source, record.Path)
	if err != nil {
		return RetirementProgress{}, err
	}
	detached, err := directoryPresent(t.journal, "data")
	if err != nil || active == detached {
		return RetirementProgress{}, errors.Join(errors.New("rollback requires one intact source inventory"), err)
	}
	from, path := t.source, record.Path
	if detached {
		from, path = t.journal, "data"
	}
	if err := verifyRetirementFiles(ctx, from, path, record.Files); err != nil {
		return RetirementProgress{}, err
	}
	if pinRollback != nil {
		if err := pinRollback(); err != nil {
			return RetirementProgress{}, err
		}
	}
	record.Phase, record.Rollback, record.HandbackSHA = "restoring", placement, sum
	if err := t.save(record, "rollback-record"); err != nil {
		return RetirementProgress{}, err
	}
	if detached {
		if err := t.rename(record.Path, "data", true); err != nil {
			return RetirementProgress{}, err
		}
	}
	if err := t.syncRename(); err != nil {
		return RetirementProgress{}, err
	}
	record.Phase = "rolled-back"
	if err := t.save(record, "rolled-back"); err != nil {
		return RetirementProgress{}, err
	}
	return t.progress(record)
}

func (t retirementTransaction) purge(ctx context.Context, record retirementRecord) (RetirementProgress, error) {
	if record.Phase == "purged" {
		return t.progress(record)
	}
	if record.Phase != "prepared" && record.Phase != "deleting" {
		return RetirementProgress{}, fmt.Errorf("cannot purge retirement in state %s", record.Phase)
	}
	active, err := directoryPresent(t.source, record.Path)
	if err != nil || active {
		return RetirementProgress{}, errors.Join(errors.New("purge requires a committed detach"), err)
	}
	archive, err := openMoveDir(t.journal, "data", false)
	switch {
	case err == nil:
		defer archive.Close()
		lease, err := v2root.ArchiveLease(archive, true)
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			progress, err := t.progress(record)
			progress.Deferred = true
			return progress, err
		}
		if err != nil {
			return RetirementProgress{}, err
		}
		defer lease.Close()
		files, err := inspectRetirementFiles(ctx, archive, record.Files, false, false, record.Phase == "deleting")
		if err != nil {
			return RetirementProgress{}, err
		}
		if record.Phase != "deleting" {
			// A prior commit may have stopped immediately after rename.
			// Persist both sides of that rename before the decision to unlink.
			if err := t.syncRename(); err != nil {
				return RetirementProgress{}, err
			}
			record.Phase = "deleting"
			if err := t.save(record, "delete-record"); err != nil {
				return RetirementProgress{}, err
			}
		}
		if err := unlinkRetirementFiles(ctx, archive, t.journal, files, record.Files, t.reach); err != nil {
			return RetirementProgress{}, err
		}
	case errors.Is(err, os.ErrNotExist) && record.Phase == "deleting":
		if err := syncMoveDir(t.journal); err != nil {
			return RetirementProgress{}, err
		}
	default:
		return RetirementProgress{}, err
	}
	record.Phase = "purged"
	if err := t.save(record, "purged"); err != nil {
		return RetirementProgress{}, err
	}
	return t.progress(record)
}

func verifyRetirementFiles(ctx context.Context, root *os.Root, path string, files []MoveFile) error {
	dir, err := openMoveDir(root, path, false)
	if err != nil {
		return err
	}
	defer dir.Close()
	_, err = inspectRetirementFiles(ctx, dir, files, false, false, false)
	return err
}

func (t retirementTransaction) save(record retirementRecord, step moveBoundary) error {
	if err := writeMoveRecord(t.journal, "record.json", record); err != nil {
		return err
	}
	return t.reach(step)
}

func (t retirementTransaction) rename(path, data string, restore bool) error {
	// Prometheus readers lock the imported inventory while pinning its
	// published blocks. A reader starting during the rename sees one side.
	lease, err := v2root.ArchiveLease(t.parent, true)
	if err != nil {
		return fmt.Errorf("archive publication is busy: %w", err)
	}
	defer lease.Close()
	active := path
	detached := filepath.Join(retirementDirectory, filepath.Base(t.journal.Name()), data)
	step := moveBoundary("detached")
	if restore {
		active, detached, step = detached, active, "reattached"
	}
	if err := t.source.Rename(active, detached); err != nil {
		return err
	}
	return t.reach(step)
}

func (t retirementTransaction) syncRename() error {
	return errors.Join(syncMoveDir(t.parent), syncMoveDir(t.journal))
}

func openRetirementParent(root *os.Root, path string) (*os.Root, error) {
	if path == v2root.NativeCatalogDir {
		return root.OpenRoot(".")
	}
	for _, dir := range []string{"prometheus", filepath.Join("prometheus", "imported")} {
		ok, err := directoryPresent(root, dir)
		if err != nil || !ok {
			return nil, errors.Join(fmt.Errorf("missing retirement parent %q", dir), err)
		}
	}
	return root.OpenRoot(filepath.Dir(path))
}

func directoryPresent(root *os.Root, path string) (bool, error) {
	info, err := root.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.IsDir() {
		return false, fmt.Errorf("expected a regular archive directory at %q", path)
	}
	return true, nil
}

func readRetirement(journal *os.Root, id string) (retirementRecord, error) {
	r, err := readMoveRecord[retirementRecord](journal, "record.json")
	if err != nil {
		return r, err
	}
	path, pathErr := retirementPath("")
	if r.Path != path {
		path, pathErr = retirementPath(filepath.Base(r.Path))
	}
	if pathErr != nil || path != r.Path || r.Version != moveVersion || r.ID != id ||
		r.Source == "" || !moveDigest(r.IntentSHA) || !moveDigest(r.PlacementSHA) ||
		!validRetirementFiles(r.Files) || !slices.Contains([]string{"prepared", "deleting", "purged", "restoring", "rolled-back"}, r.Phase) {
		return r, errors.New("invalid retirement record")
	}
	restoring := r.Phase == "restoring" || r.Phase == "rolled-back"
	if restoring {
		if r.Rollback == nil || r.Rollback.Validate() != nil ||
			r.Rollback.Predecessor != r.PlacementSHA || !moveDigest(r.HandbackSHA) {
			return r, errors.New("invalid retirement handback record")
		}
	} else if r.Rollback != nil || r.HandbackSHA != "" {
		return r, errors.New("unexpected retirement handback record")
	}
	return r, nil
}

func (t retirementTransaction) progress(record retirementRecord) (RetirementProgress, error) {
	progress := RetirementProgress{
		ID: record.ID, Source: record.Source, Phase: record.Phase,
		PlacementSHA256: record.PlacementSHA, Files: len(record.Files),
	}
	if record.Phase == "prepared" {
		active, err := directoryPresent(t.source, record.Path)
		if err != nil {
			return RetirementProgress{}, err
		}
		if !active {
			detached, err := directoryPresent(t.journal, "data")
			if err != nil || !detached {
				return RetirementProgress{}, errors.Join(errors.New("missing prepared retirement data"), err)
			}
			progress.Phase = "detached"
		}
	}
	if record.Phase == "rolled-back" && record.Rollback != nil {
		progress.PlacementSHA256 = record.Rollback.Digest()
	}
	for _, file := range record.Files {
		progress.Bytes += file.Bytes
	}
	return progress, nil
}

// ReadRetirementProgress observes the source journal without acquiring a
// writer lock or opening a catalog that may already have been detached.
func ReadRetirementProgress(root, id string) (RetirementProgress, error) {
	if !moveID.MatchString(id) {
		return RetirementProgress{}, errors.New("invalid retirement ID")
	}
	source, err := os.OpenRoot(root)
	if err != nil {
		return RetirementProgress{}, err
	}
	defer source.Close()
	journal, err := openMoveDir(source, filepath.Join(retirementDirectory, id), false)
	if err != nil {
		return RetirementProgress{}, err
	}
	defer journal.Close()
	record, err := readRetirement(journal, id)
	if err != nil {
		return RetirementProgress{}, err
	}
	return (retirementTransaction{source: source, journal: journal}).progress(record)
}

// GraphiteDetached identifies legitimate absence of the donor catalog. A
// missing or corrupt ordinary catalog is still an error for the read listener.
func GraphiteDetached(source *os.Root) (bool, error) {
	dir, err := openMoveDir(source, retirementDirectory, false)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer dir.Close()
	list, err := dir.Open(".")
	if err != nil {
		return false, err
	}
	entries, err := list.ReadDir(-1)
	if err = errors.Join(err, list.Close()); err != nil {
		return false, err
	}
	for _, entry := range entries {
		if !entry.IsDir() || !moveID.MatchString(entry.Name()) {
			return false, errors.New("invalid retirement journal directory")
		}
		journal, err := openMoveDir(dir, entry.Name(), false)
		if err != nil {
			return false, err
		}
		record, err := readRetirement(journal, entry.Name())
		if errors.Is(err, os.ErrNotExist) {
			_ = journal.Close()
			continue // An incomplete prepare has not changed visibility.
		}
		if err != nil {
			return false, errors.Join(err, journal.Close())
		}
		if record.Path != v2root.NativeCatalogDir || record.Phase == "rolled-back" {
			_ = journal.Close()
			continue
		}
		progress, err := (retirementTransaction{source: source, journal: journal}).progress(record)
		if err = errors.Join(err, journal.Close()); err != nil {
			return false, err
		}
		if progress.Phase != "prepared" {
			return true, nil
		}
	}
	return false, nil
}
