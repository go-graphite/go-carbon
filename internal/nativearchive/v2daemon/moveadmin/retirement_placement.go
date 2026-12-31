package moveadmin

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2placement"
)

// A handback advances placement without rewriting a verified adoption or
// changing its read roots. The pending file reserves that successor until
// the donor has durably reattached its archive.
type retirementHandback struct {
	Source      string                   `json:"source"`
	SourceRoot  string                   `json:"source_root"`
	Placement   v2placement.Document     `json:"placement"`
	Activations []v2placement.Activation `json:"activations"`
}

func handbackName(current Adoption) string {
	return "handback-" + current.Intent.Request.ID + ".json"
}

func readHandback(moves *os.Root, current Adoption) (*retirementHandback, error) {
	if current.Version == 0 {
		return nil, nil
	}
	name := handbackName(current)
	if _, err := moves.Lstat("pending-" + name); err == nil {
		return nil, errors.New("retirement handback pending; resume the rollback")
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	record, err := readMoveRecord[retirementHandback](moves, name)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	before, err := readPlacement(moves, current)
	if err != nil {
		return nil, err
	}
	adopted, err := readMoveRecord[[]v2placement.Activation](moves, filepath.Join(generationName(current.Intent.Request.ID), "activations.json"))
	if err != nil || adoptionDigest(adopted) != current.ActivationSHA {
		return nil, errors.Join(errors.New("invalid adopted activation receipts"), err)
	}
	err = v2placement.ValidateRetirementRollback(before, record.Placement, adopted, record.Activations,
		record.Source, current.Intent.Request.SnapshotSHA256)
	return &record, err
}

func effectivePlacementDigest(moves *os.Root, current Adoption) (string, error) {
	handback, err := readHandback(moves, current)
	if err != nil {
		return "", err
	}
	if handback != nil {
		return handback.Placement.Digest(), nil
	}
	return current.PlacementSHA256, nil
}

// ReadMovePlacement returns the current adoption's effective placement,
// including a completed retirement handback, for explicit routing consumers.
func ReadMovePlacement(root string) (v2placement.Document, error) {
	r, err := os.OpenRoot(root)
	if err != nil {
		return v2placement.Document{}, err
	}
	defer r.Close()
	moves, err := openMoveDir(r, moveDirectory, false)
	if err != nil {
		return v2placement.Document{}, err
	}
	defer moves.Close()
	current, err := currentAdoption(moves)
	if err != nil {
		return v2placement.Document{}, err
	}
	if current.Version == 0 {
		return v2placement.Document{}, errors.New("no committed move placement")
	}
	handback, err := readHandback(moves, current)
	if err != nil {
		return v2placement.Document{}, err
	}
	if handback != nil {
		return handback.Placement, nil
	}
	return readPlacement(moves, current)
}

// matchHandback checks retries before they can change source visibility.
func matchHandback(moves *os.Root, name string, want retirementHandback) (bool, error) {
	got, err := readMoveRecord[retirementHandback](moves, name)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if adoptionDigest(got) != adoptionDigest(want) {
		return false, fmt.Errorf("retirement handback %q is pinned to different inputs", name)
	}
	return true, nil
}
