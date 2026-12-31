package moveadmin

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core/movecatalog"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2placement"
	"github.com/go-graphite/go-carbon/internal/v2root"
	"github.com/oklog/ulid/v2"
)

const retirementDirectory = v2root.RetirementDirectory

// RetirementPlan binds the local source and exact sealed inventory to a
// committed adoption. Files use paths relative to the source publication.
type RetirementPlan struct {
	AdoptionPlan
	SourceRoot  string
	Source      string
	Block       string // Verified imported block ULID. Empty for Graphite.
	SnapshotSHA string
	Files       []MoveFile
	Rollback    *v2placement.Document
	Handback    []v2placement.Activation
}

type retirementRecord struct {
	Version      int                   `json:"version"`
	ID           string                `json:"id"`
	Source       string                `json:"source"`
	Path         string                `json:"path"`
	IntentSHA    string                `json:"intent_sha256"`
	PlacementSHA string                `json:"placement_sha256"`
	Files        []MoveFile            `json:"files"`
	Phase        string                `json:"phase"`
	Rollback     *v2placement.Document `json:"rollback_placement,omitempty"`
	HandbackSHA  string                `json:"handback_sha256,omitempty"`
}

// RetirementProgress reports the physical inventory separately from the
// placement generation. Bytes are logical file bytes, not filesystem blocks.
type RetirementProgress struct {
	ID              string `json:"id"`
	Source          string `json:"source"`
	Phase           string `json:"phase"`
	PlacementSHA256 string `json:"placement_sha256"`
	Files           int    `json:"files"`
	Bytes           int64  `json:"bytes"`
	Deferred        bool   `json:"deferred,omitempty"`
}

func retirementPath(block string) (string, error) {
	if block == "" {
		return v2root.NativeCatalogDir, nil
	}
	id, err := ulid.ParseStrict(block)
	if err != nil || id.String() != block {
		return "", errors.New("retirement requires a canonical block ULID")
	}
	return filepath.Join("prometheus", "imported", block), nil
}

// Retire re-verifies the current destination under its owner lock on every
// request that can change the donor. The source remains a fenced offline owner.
func (a *MoveAdmin) Retire(ctx context.Context, action string, plan RetirementPlan, check MoveCheck) (RetirementProgress, error) {
	if !moveID.MatchString(plan.ID) {
		return RetirementProgress{}, errors.New("invalid retirement ID")
	}
	moves, err := openMoveDir(a.root, moveDirectory, false)
	if err != nil {
		return RetirementProgress{}, err
	}
	defer moves.Close()
	current, err := currentAdoption(moves)
	if err != nil {
		return RetirementProgress{}, err
	}
	if current.Intent.Request.ID != plan.ID {
		return RetirementProgress{}, errors.New("retirement requires this move as the current committed adoption")
	}
	placement, err := readPlacement(moves, current)
	if err != nil {
		return RetirementProgress{}, err
	}
	receipt, err := a.Verify(ctx, plan.AdoptionPlan, check)
	if err != nil {
		return RetirementProgress{}, err
	}
	if plan.SnapshotSHA != receipt.Intent.Request.SnapshotSHA256 {
		return RetirementProgress{}, errors.New("retirement inventory differs from the verified copy")
	}
	if err := v2placement.AuthorizeRetirement(plan.Before, plan.After, placement, plan.Activations, plan.Source, receipt.Intent.Request.SnapshotSHA256); err != nil {
		return RetirementProgress{}, err
	}
	if err := refuseUnfinishedMoves(moves, receipt.Intent.Names, current); err != nil {
		return RetirementProgress{}, err
	}
	path, err := retirementPath(plan.Block)
	if err != nil {
		return RetirementProgress{}, err
	}
	source, err := openRetirementSource(plan.SourceRoot, a.Path(), path)
	if err != nil {
		return RetirementProgress{}, err
	}
	defer source.Close()
	lock, err := lockRetirementSource(source, path)
	if err != nil {
		return RetirementProgress{}, fmt.Errorf("lock source owner: %w", err)
	}
	defer lock.Close()
	if err := checkRetirementSource(source, path, receipt.Intent.Names); err != nil {
		return RetirementProgress{}, err
	}
	if err := refuseOverlappingRetirements(source, path, plan.ID); err != nil {
		return RetirementProgress{}, err
	}
	var handback retirementHandback
	var pending, published bool
	final := handbackName(current)
	pendingName := "pending-" + final
	if action == "rollback" {
		if plan.Rollback == nil {
			return RetirementProgress{}, errors.New("rollback requires a fenced successor placement")
		}
		if err := v2placement.ValidateRetirementRollback(placement, *plan.Rollback, plan.Activations, plan.Handback, plan.Source, receipt.Intent.Request.SnapshotSHA256); err != nil {
			return RetirementProgress{}, err
		}
		handback = retirementHandback{plan.Source, source.Name(), *plan.Rollback, plan.Handback}
		pending, err = matchHandback(moves, pendingName, handback)
		if err != nil {
			return RetirementProgress{}, err
		}
		published, err = matchHandback(moves, final, handback)
		if err != nil {
			return RetirementProgress{}, err
		}
	} else {
		handback, err := readHandback(moves, current)
		if err != nil {
			return RetirementProgress{}, err
		}
		if handback != nil {
			return RetirementProgress{}, errors.New("retirement cannot continue after a placement handback")
		}
	}
	record := retirementRecord{
		Version: moveVersion, ID: plan.ID, Source: plan.Source, Path: path,
		IntentSHA: receipt.IntentSHA256, PlacementSHA: placement.Digest(), Files: plan.Files, Phase: "prepared",
	}
	progress, err := runRetirement(ctx, source, action, record, plan.Rollback, plan.Handback, func() error {
		if pending {
			return syncMoveDir(moves)
		}
		if published {
			return errors.New("published handback requires a restored donor")
		}
		return writeMoveRecord(moves, pendingName, handback)
	}, nil)
	if err != nil || action != "rollback" {
		return progress, err
	}
	if !published {
		if err := moves.Rename(pendingName, final); err != nil {
			return RetirementProgress{}, err
		}
	}
	return progress, syncMoveDir(moves)
}

func lockRetirementSource(source *os.Root, path string) (*os.File, error) {
	if path == v2root.NativeCatalogDir {
		return v2root.AcquireExisting(source, false)
	}
	parent, err := openRetirementParent(source, path)
	if err != nil {
		return nil, err
	}
	defer parent.Close()
	// Older immutable imports may not have a root lock file.
	if _, err := source.Lstat("restart.lock"); errors.Is(err, os.ErrNotExist) {
		f, err := source.OpenFile("restart.lock", os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err == nil {
			err = errors.Join(f.Sync(), f.Close(), syncMoveDir(source))
		}
		if err != nil && !errors.Is(err, os.ErrExist) {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	return v2root.AcquireExisting(source, false)
}

func readPlacement(moves *os.Root, current Adoption) (v2placement.Document, error) {
	f, err := moves.Open(filepath.Join(generationName(current.Intent.Request.ID), "placement.json"))
	if err != nil {
		return v2placement.Document{}, err
	}
	defer f.Close()
	doc, err := v2placement.Decode(f)
	if err != nil || doc.Digest() != current.PlacementSHA256 {
		return v2placement.Document{}, errors.Join(errors.New("invalid active retirement placement"), err)
	}
	return doc, nil
}

func openRetirementSource(path, destination, archive string) (*os.Root, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	path, err = filepath.EvalSymlinks(path)
	if err != nil {
		return nil, err
	}
	if withinPath(path, destination) || withinPath(destination, path) {
		return nil, errors.New("retirement source and destination must be disjoint")
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	if path != root.Name() || !filepath.IsLocal(archive) {
		return nil, errors.Join(errors.New("invalid retirement source"), root.Close())
	}
	return root, nil
}

func withinPath(parent, child string) bool {
	rel, err := filepath.Rel(parent, child)
	return err == nil && filepath.IsLocal(rel)
}

func checkRetirementSource(source *os.Root, archive string, names []movecatalog.MoveName) error {
	for _, path := range []string{"restart.json", "moves/current"} {
		if _, err := source.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			return errors.Join(fmt.Errorf("source still has writable or adopted owner state at %s", path), err)
		}
	}
	if archive == v2root.NativeCatalogDir {
		entries, err := fs.ReadDir(source.FS(), ".")
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), "owner-") && entry.Name() != archive {
				return errors.New("retirement requires exactly one sealed Graphite owner")
			}
		}
	}
	moves, err := openMoveDir(source, moveDirectory, false)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer moves.Close()
	return refuseUnfinishedMoves(moves, names, Adoption{})
}

func refuseUnfinishedMoves(moves *os.Root, names []movecatalog.MoveName, current Adoption) error {
	entries, err := fs.ReadDir(moves.FS(), ".")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, "pending-handback-") {
			continue // The matching handback is checked independently.
		}
		if strings.HasPrefix(name, "pending-") || strings.HasPrefix(name, "applying-") {
			return fmt.Errorf("unfinished move %q may reference retiring groups", name)
		}
		id, staged := strings.CutPrefix(name, "staged-")
		if !staged {
			continue
		}
		_, found, err := findAdoption(moves, current, id)
		if err != nil {
			return err
		}
		if found {
			continue
		}
		intent, err := readMoveRecord[MoveIntent](moves, filepath.Join(name, "intent.json"))
		if err != nil {
			return err
		}
		if slices.ContainsFunc(intent.Names, func(n movecatalog.MoveName) bool {
			return slices.ContainsFunc(names, func(m movecatalog.MoveName) bool { return n.Group == m.Group })
		}) {
			return fmt.Errorf("unfinished move %q references a retiring group", id)
		}
	}
	return nil
}

func refuseOverlappingRetirements(source *os.Root, archive, id string) error {
	retirements, err := openMoveDir(source, retirementDirectory, false)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer retirements.Close()
	entries, err := fs.ReadDir(retirements.FS(), ".")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		other := entry.Name()
		if other == id {
			continue
		}
		if !entry.IsDir() || !moveID.MatchString(other) {
			return fmt.Errorf("invalid retirement journal %q", other)
		}
		journal, err := openMoveDir(retirements, other, false)
		if err != nil {
			return err
		}
		record, err := readRetirement(journal, other)
		closeErr := journal.Close()
		if errors.Is(err, os.ErrNotExist) && closeErr == nil {
			continue // Preparation did not durably pin any inventory.
		}
		if err = errors.Join(err, closeErr); err != nil {
			return err
		}
		if record.Path == archive && record.Phase != "purged" && record.Phase != "rolled-back" {
			return fmt.Errorf("unfinished retirement %q references %s", other, archive)
		}
	}
	return nil
}
