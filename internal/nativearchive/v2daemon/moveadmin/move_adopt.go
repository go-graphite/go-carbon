package moveadmin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2placement"
)

const generationVersion = 1

// Adoption records one verified generation. The placement document and read
// roots named here are installed before the current pointer can select them.
type Adoption struct {
	Version         int        `json:"version"`
	Intent          MoveIntent `json:"intent"`
	IntentSHA256    string     `json:"intent_sha256"`
	Previous        string     `json:"previous,omitempty"`
	PlacementSHA256 string     `json:"placement_sha256"`
	ActivationSHA   string     `json:"activation_sha256"`
	Graphite        string     `json:"graphite,omitempty"`
	Prometheus      string     `json:"prometheus,omitempty"`
	Files           []MoveFile `json:"files"`
}

type MoveFile struct {
	Name   string `json:"name"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

// AdoptionPlan carries the operator-supplied placement handoff evidence.
type AdoptionPlan struct {
	ID          string
	IntentSHA   string
	Replica     string
	Before      v2placement.Document
	After       v2placement.Document
	Activations []v2placement.Activation
}

// MoveBuilder receives the old generation's paths, pinned by the move
// owner. Exactly one namespace is written to the unpublished generation dir.
type MoveBuilder func(ctx context.Context, intent MoveIntent, staged, oldGraphite, oldPrometheus, dest string) (graphite, prometheus bool, err error)
type MoveCheck func(ctx context.Context, dir *os.Root, intent MoveIntent) (MovePayload, error)

func (a *MoveAdmin) Adopt(ctx context.Context, plan AdoptionPlan, check MoveCheck, build MoveBuilder) (Adoption, bool, error) {
	return a.adopt(ctx, plan, check, build, nil)
}

func (a *MoveAdmin) adopt(ctx context.Context, plan AdoptionPlan, check MoveCheck, build MoveBuilder, boundary func(moveBoundary) error) (Adoption, bool, error) {
	moves, err := openMoveDir(a.root, moveDirectory, false)
	if err != nil {
		return Adoption{}, false, err
	}
	defer moves.Close()
	current, err := currentAdoption(moves)
	if err != nil {
		return Adoption{}, false, err
	}
	intent, stage, err := a.checkStage(ctx, moves, plan.ID, plan.IntentSHA, check)
	if err != nil {
		return Adoption{}, false, err
	}
	defer stage.Close()
	want, err := plan.receipt(intent)
	if err != nil {
		return Adoption{}, false, err
	}
	if committed, found, err := findAdoption(moves, current, plan.ID); found || err != nil {
		if err == nil && !sameAdoption(committed, want) {
			err = errors.New("move is already committed with another placement or intent")
		}
		if err == nil {
			err = syncMoveDir(moves)
		}
		return committed, false, err
	}
	if current.Version != 0 {
		activeDigest, err := effectivePlacementDigest(moves, current)
		if err != nil {
			return Adoption{}, false, err
		}
		if activeDigest != intent.Request.MapSHA256 {
			return Adoption{}, false, v2placement.ErrStaleEpoch
		}
	}
	step := func(name moveBoundary) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if boundary != nil {
			return boundary(name)
		}
		return nil
	}
	if err := step("verified"); err != nil {
		return Adoption{}, false, err
	}
	want.Previous = current.Intent.Request.ID
	final, pending := generationName(plan.ID), "applying-"+plan.ID
	dir, already, err := openMoveOperation(moves, final, pending)
	if err != nil {
		return Adoption{}, false, err
	}
	if already {
		defer dir.Close()
		saved, err := readAdoption(moves, plan.ID)
		if err != nil || !sameAdoption(saved, want) || saved.Previous != want.Previous {
			return Adoption{}, false, errors.Join(errors.New("unpublished generation differs from the verified move"), err)
		}
		if err := verifyAdoption(ctx, dir, saved); err != nil {
			return Adoption{}, false, err
		}
		want = saved
	} else {
		// Incomplete generations cannot have any readers. Rebuild them
		// from the reverified stage, including after process death.
		if err := dir.Close(); err != nil {
			return Adoption{}, false, err
		}
		if err := moves.RemoveAll(pending); err != nil {
			return Adoption{}, false, err
		}
		dir, err = openMoveDir(moves, pending, true)
		if err != nil {
			return Adoption{}, false, err
		}
		defer dir.Close()
		want, err = a.prepareAdoption(ctx, dir, stage.Name(), current, want, plan, build)
		if err != nil {
			return Adoption{}, false, err
		}
		if err := step("prepared"); err != nil {
			return Adoption{}, false, err
		}
		if err := moves.Rename(pending, final); err != nil {
			return Adoption{}, false, err
		}
	}
	if err := syncMoveDir(moves); err != nil {
		return Adoption{}, false, err
	}
	if err := step("generation"); err != nil {
		return Adoption{}, false, err
	}
	if err := publishAdoption(moves, final); err != nil {
		return Adoption{}, false, err
	}
	if err := step("published"); err != nil {
		return Adoption{}, false, err
	}
	return want, true, syncMoveDir(moves)
}

func (a *MoveAdmin) prepareAdoption(ctx context.Context, dir *os.Root, stage string, current, want Adoption, plan AdoptionPlan, build MoveBuilder) (Adoption, error) {
	oldGraphite := a.Path()
	oldPrometheus := ""
	if current.Graphite != "" {
		oldGraphite = filepath.Join(a.Path(), moveDirectory, current.Graphite)
	}
	if current.Prometheus != "" {
		oldPrometheus = filepath.Join(a.Path(), moveDirectory, current.Prometheus)
	}
	graphite, prometheus, err := build(ctx, want.Intent, stage, oldGraphite, oldPrometheus, dir.Name())
	if err != nil {
		return want, err
	}
	want.Graphite, want.Prometheus = current.Graphite, current.Prometheus
	switch {
	case graphite && !prometheus:
		want.Graphite = generationName(plan.ID) + "/graphite"
	case prometheus && !graphite:
		want.Prometheus = generationName(plan.ID) + "/prom"
	default:
		return want, errors.New("a move must prepare exactly one namespace")
	}
	for _, artifact := range []struct{ name, path string }{{"graphite", want.Graphite}, {"prom", want.Prometheus}} {
		if artifact.path != "" && artifact.path != generationName(plan.ID)+"/"+artifact.name {
			if err := dir.Symlink("../"+artifact.path, artifact.name); err != nil {
				return want, err
			}
		}
	}
	if err := writeMoveRecord(dir, "placement.json", plan.After); err != nil {
		return want, err
	}
	if err := writeMoveRecord(dir, "activations.json", plan.Activations); err != nil {
		return want, err
	}
	want.Files, err = inventoryAdoption(ctx, dir, want)
	if err != nil {
		return want, err
	}
	return want, writeMoveRecord(dir, "receipt.json", want)
}

func publishAdoption(moves *os.Root, target string) error {
	const next = ".current-next"
	if err := moves.Remove(next); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := moves.Symlink(target, next); err != nil {
		return err
	}
	return moves.Rename(next, "current")
}

func (p AdoptionPlan) receipt(intent MoveIntent) (Adoption, error) {
	if len(p.Activations) == 0 || p.ID != intent.Request.ID || p.Before.Digest() != intent.Request.MapSHA256 || p.After.Operation != p.ID {
		return Adoption{}, v2placement.ErrStaleEpoch
	}
	if err := p.Before.ValidateTransition(p.After, p.Activations); err != nil {
		return Adoption{}, err
	}
	// The receipt activates exactly the groups represented in the stage,
	// for its one routed replica, and binds coverage to the verified copy.
	groups := make(map[string]uint64)
	for _, name := range intent.Names {
		groups[name.Group] = name.Epoch
	}
	if len(groups) != len(p.Activations) {
		return Adoption{}, errors.New("activation scopes differ from staged groups")
	}
	byGroup := make(map[string]v2placement.Group, len(p.After.Groups))
	for _, nextGroup := range p.After.Groups {
		byGroup[nextGroup.Selector.GroupID()] = nextGroup
	}
	for _, oldGroup := range p.Before.Groups {
		group := oldGroup.Selector.GroupID()
		for _, old := range oldGroup.Replicas {
			if _, moved := groups[group]; moved && old.ID == p.Replica {
				continue
			}
			next := byGroup[group].Replicas
			i := slices.IndexFunc(next, func(r v2placement.Replica) bool { return r.ID == old.ID })
			if i == -1 || !reflect.DeepEqual(old, next[i]) {
				return Adoption{}, fmt.Errorf("unrelated placement changed for %s/%s", group, old.ID)
			}
		}
	}
	for _, evidence := range p.Activations {
		f, c := evidence.Fence, evidence.Coverage
		epoch, found := groups[f.Group]
		if !found || f.Replica != p.Replica || f.Epoch != epoch || c.Store != intent.Request.Destination ||
			c.Roots.Parts != intent.Request.SnapshotSHA256 {
			return Adoption{}, fmt.Errorf("activation does not cover the staged snapshot of %s: %w", f.Group, v2placement.ErrStaleEpoch)
		}
		delete(groups, f.Group)
	}
	return Adoption{
		Version: generationVersion, Intent: intent, IntentSHA256: adoptionDigest(intent),
		PlacementSHA256: p.After.Digest(), ActivationSHA: adoptionDigest(p.Activations),
	}, nil
}

func adoptionDigest(value any) string {
	raw, _ := json.Marshal(value)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func sameAdoption(a, b Adoption) bool {
	return a.IntentSHA256 == b.IntentSHA256 && a.PlacementSHA256 == b.PlacementSHA256 && a.ActivationSHA == b.ActivationSHA
}

func generationName(id string) string { return "adopted-" + id }

func currentAdoption(moves *os.Root) (Adoption, error) {
	target, err := moves.Readlink("current")
	if errors.Is(err, os.ErrNotExist) {
		return Adoption{}, nil
	}
	if err != nil {
		return Adoption{}, err
	}
	id, ok := strings.CutPrefix(target, "adopted-")
	if !ok || !moveID.MatchString(id) {
		return Adoption{}, errors.New("invalid current move generation")
	}
	return readAdoption(moves, id)
}

func readAdoption(moves *os.Root, id string) (Adoption, error) {
	dir, err := openMoveDir(moves, generationName(id), false)
	if err != nil {
		return Adoption{}, err
	}
	defer dir.Close()
	r, err := readMoveRecord[Adoption](dir, "receipt.json")
	if err != nil {
		return r, err
	}
	if r.Version != generationVersion || r.Intent.Request.ID != id || !r.Intent.Request.valid() ||
		adoptionDigest(r.Intent) != r.IntentSHA256 || !moveDigest(r.PlacementSHA256) || !moveDigest(r.ActivationSHA) ||
		r.Previous != "" && !moveID.MatchString(r.Previous) || !validGenerationPath(r.Graphite, "graphite") || !validGenerationPath(r.Prometheus, "prom") {
		return r, errors.New("invalid committed adoption receipt")
	}
	_, sum, err := v2part.FingerprintFile(context.Background(), dir, "placement.json")
	if err != nil {
		return r, err
	}
	if hex.EncodeToString(sum[:]) != r.PlacementSHA256 {
		return r, errors.New("committed placement digest differs from its receipt")
	}
	return r, nil
}

func validGenerationPath(path, suffix string) bool {
	if path == "" {
		return true
	}
	parent, tail, found := strings.Cut(path, "/")
	id, adopted := strings.CutPrefix(parent, "adopted-")
	return found && tail == suffix && adopted && moveID.MatchString(id)
}

func findAdoption(moves *os.Root, current Adoption, id string) (Adoption, bool, error) {
	seen := make(map[string]bool)
	for current.Version != 0 {
		key := current.Intent.Request.ID
		if seen[key] {
			return Adoption{}, false, errors.New("cyclic move generation history")
		}
		seen[key] = true
		if key == id {
			return current, true, nil
		}
		if current.Previous == "" {
			break
		}
		previous, err := readAdoption(moves, current.Previous)
		if err != nil {
			return Adoption{}, false, err
		}
		digest, err := effectivePlacementDigest(moves, previous)
		if err != nil {
			return Adoption{}, false, err
		}
		if digest != current.Intent.Request.MapSHA256 {
			return Adoption{}, false, errors.New("broken move placement chain")
		}
		current = previous
	}
	return Adoption{}, false, nil
}

func inventoryAdoption(ctx context.Context, dir *os.Root, receipt Adoption) ([]MoveFile, error) {
	var files []MoveFile
	err := fs.WalkDir(dir.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() || name == "receipt.json" {
			return nil
		}
		if entry.Type()&os.ModeSymlink != 0 && (name == "graphite" || name == "prom") {
			path := receipt.Graphite
			if name == "prom" {
				path = receipt.Prometheus
			}
			target, err := dir.Readlink(name)
			if err != nil || path == "" || path == generationName(receipt.Intent.Request.ID)+"/"+name || target != "../"+path {
				return errors.Join(fmt.Errorf("invalid adopted reference %q", name), err)
			}
			files = append(files, MoveFile{name, int64(len(target)), adoptionDigest(target)})
			return nil
		}
		if !entry.Type().IsRegular() {
			return fmt.Errorf("unexpected adoption file %q", name)
		}
		size, sum, err := v2part.FingerprintFile(ctx, dir, name)
		if err == nil {
			files = append(files, MoveFile{name, int64(size), hex.EncodeToString(sum[:])})
		}
		return err
	})
	return files, err
}

func verifyAdoption(ctx context.Context, dir *os.Root, record Adoption) error {
	files, err := inventoryAdoption(ctx, dir, record)
	if err != nil {
		return err
	}
	for i, file := range files {
		if i >= len(record.Files) {
			return fmt.Errorf("adopted generation files differ: unexpected %q", file.Name)
		}
		if file != record.Files[i] {
			return fmt.Errorf("adopted generation files differ at %q (expected %q)", file.Name, record.Files[i].Name)
		}
	}
	if len(files) != len(record.Files) {
		return fmt.Errorf("adopted generation files differ: missing %q", record.Files[len(files)].Name)
	}
	return nil
}

func (a *MoveAdmin) checkStage(ctx context.Context, moves *os.Root, id, expected string, check MoveCheck) (_ MoveIntent, result *os.Root, err error) {
	if !moveID.MatchString(id) || !moveDigest(expected) {
		return MoveIntent{}, nil, errors.New("invalid move ID or expected intent digest")
	}
	dir, err := openMoveDir(moves, "staged-"+id, false)
	if err != nil {
		return MoveIntent{}, nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, dir.Close())
		}
	}()
	intent, err := readMoveRecord[MoveIntent](dir, "intent.json")
	if err != nil {
		return intent, nil, err
	}
	_, intentSum, err := v2part.FingerprintFile(ctx, dir, "intent.json")
	if err != nil {
		return intent, nil, err
	}
	request, err := readMoveRecord[MoveRequest](dir, "request.json")
	if err != nil {
		return intent, nil, err
	}
	base, err := readMoveRecord[moveOwnerRecord](moves, "owner.json")
	if err != nil {
		return intent, nil, err
	}
	owner := a.ownerRecord(request.Destination, request.MapSHA256)
	if hex.EncodeToString(intentSum[:]) != expected || adoptionDigest(intent) != expected || intent.Version != moveVersion || !request.valid() || request.ID != id ||
		intent.Request != request || intent.Owner != owner || !sameOwner(base, owner) {
		return intent, nil, errors.New("staged move intent differs from the bound owner or request")
	}
	payload, err := check(ctx, dir, intent)
	if err != nil {
		return intent, nil, err
	}
	if payload.Format != intent.Format || payload.Parts != intent.Parts || payload.Files != intent.Files {
		return intent, nil, errors.New("staged copy inventory differs from the intent")
	}
	reserved, err := readMoveReservations(moves, base)
	if err != nil {
		return intent, nil, err
	}
	names, err := a.owner.Remap(ctx, payload.Keys, payload.Source, reserved)
	if err != nil {
		return intent, nil, err
	}
	if !slices.Equal(names, intent.Names) {
		return intent, nil, errors.New("staged move names or destination IDs differ from verified reservations")
	}
	return intent, dir, nil
}

func sameOwner(a, b moveOwnerRecord) bool {
	a.MapSHA256 = b.MapSHA256
	return a == b
}

func (a *MoveAdmin) WriteGraphiteMove(ctx context.Context, intent MoveIntent, active, staged, dest string) error {
	return a.owner.WriteGraphiteMove(ctx, active, staged, dest, intent.Request.ID, intent.Names)
}

// Verify checks a committed move against the original inputs and the immutable
// published files. The current placement is resolved through the same pointer
// used by read opens.
func (a *MoveAdmin) Verify(ctx context.Context, plan AdoptionPlan, check MoveCheck) (Adoption, error) {
	moves, err := openMoveDir(a.root, moveDirectory, false)
	if err != nil {
		return Adoption{}, err
	}
	defer moves.Close()
	current, err := currentAdoption(moves)
	if err != nil {
		return Adoption{}, err
	}
	got, found, err := findAdoption(moves, current, plan.ID)
	if err != nil || !found {
		return Adoption{}, errors.Join(errors.New("move is not committed"), err)
	}
	intent, stage, err := a.checkStage(ctx, moves, plan.ID, plan.IntentSHA, check)
	if err != nil {
		return Adoption{}, err
	}
	defer stage.Close()
	want, err := plan.receipt(intent)
	if err != nil || !sameAdoption(got, want) {
		return Adoption{}, errors.Join(errors.New("committed move differs from verification inputs"), err)
	}
	dir, err := openMoveDir(moves, generationName(plan.ID), false)
	if err != nil {
		return Adoption{}, err
	}
	defer dir.Close()
	return got, verifyAdoption(ctx, dir, got)
}

// ReadGraphiteRoot pins the path selected by one atomic publication. Storectl
// can open the returned immutable generation without following a mutable link.
func ReadGraphiteRoot(root string) (string, error) {
	r, err := os.OpenRoot(root)
	if err != nil {
		return "", err
	}
	defer r.Close()
	moves, err := openMoveDir(r, moveDirectory, false)
	if errors.Is(err, os.ErrNotExist) {
		return root, nil
	}
	if err != nil {
		return "", err
	}
	defer moves.Close()
	current, err := currentAdoption(moves)
	if err != nil || current.Graphite == "" {
		return root, err
	}
	return filepath.Join(root, moveDirectory, current.Graphite), nil
}
