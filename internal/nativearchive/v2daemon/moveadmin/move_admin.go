package moveadmin

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"strings"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core/movecatalog"
)

const moveDirectory = "moves"

// MoveAdmin owns the existing native root lock until Close. Only explicit
// offline move commands open this catalog.
type MoveAdmin struct {
	owner *movecatalog.MoveOwner
	root  *os.Root
}

func OpenMoveAdmin(ctx context.Context, path string) (_ *MoveAdmin, err error) {
	owner, err := movecatalog.OpenMoveOwner(ctx, path)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(owner.Path())
	if err != nil {
		return nil, errors.Join(err, owner.Close())
	}
	return &MoveAdmin{owner, root}, nil
}

func (a *MoveAdmin) Close() error { return errors.Join(a.root.Close(), a.owner.Close()) }
func (a *MoveAdmin) Path() string { return a.owner.Path() }

func (a *MoveAdmin) ownerRecord(destination, digest string) moveOwnerRecord {
	group, catalog := a.owner.Identity()
	return moveOwnerRecord{moveVersion, destination, digest, group, catalog}
}

// Bind pins the store incarnation and placement generation to the committed
// dictionary. Rebinding and advancing authority are outside the stage protocol.
func (a *MoveAdmin) Bind(destination, digest string) (bool, error) {
	if destination == "" || !moveDigest(digest) {
		return false, errors.New("invalid move owner identity")
	}
	moves, err := openMoveDir(a.root, moveDirectory, true)
	if err != nil {
		return false, err
	}
	defer moves.Close()
	want := a.ownerRecord(destination, digest)
	current, err := readMoveRecord[moveOwnerRecord](moves, "owner.json")
	switch {
	case errors.Is(err, os.ErrNotExist):
		return true, writeMoveRecord(moves, "owner.json", want)
	case err != nil:
		return false, err
	case current != want:
		return false, errors.New("destination already bound to another placement or catalog")
	default:
		return false, syncMoveDir(moves)
	}
}

// MovePayload supplies verified receipt keys and the immutable store inventory.
type MovePayload struct {
	Format string
	Parts  int
	Files  int
	Keys   []movecatalog.MoveKey
	Source map[string]movecatalog.MoveSource
}

type moveBoundary string

const (
	moveRequestPinned  moveBoundary = "request"
	movePayloadWritten moveBoundary = "payload"
	moveIntentWritten  moveBoundary = "intent"
	movePublished      moveBoundary = "publish"
)

// Stage writes an invisible move intent and its payload with one final atomic
// rename. prepare must verify both receipts and all bytes even on a retry.
func (a *MoveAdmin) Stage(ctx context.Context, request MoveRequest,
	prepare func(dir string, published bool) (MovePayload, error)) (MoveIntent, bool, error) {
	return a.stage(ctx, request, prepare, nil)
}

func (a *MoveAdmin) stage(ctx context.Context, request MoveRequest,
	prepare func(string, bool) (MovePayload, error), boundary func(moveBoundary) error) (MoveIntent, bool, error) {
	if !request.valid() {
		return MoveIntent{}, false, errors.New("invalid move request")
	}
	moves, err := openMoveDir(a.root, moveDirectory, false)
	if err != nil {
		return MoveIntent{}, false, err
	}
	defer moves.Close()
	binding, err := readMoveRecord[moveOwnerRecord](moves, "owner.json")
	if err != nil {
		return MoveIntent{}, false, err
	}
	current, err := currentAdoption(moves)
	if err != nil {
		return MoveIntent{}, false, err
	}
	activeDigest := binding.MapSHA256
	if current.Version != 0 {
		activeDigest, err = effectivePlacementDigest(moves, current)
		if err != nil {
			return MoveIntent{}, false, err
		}
	}
	wantOwner := a.ownerRecord(request.Destination, request.MapSHA256)
	if !sameOwner(binding, wantOwner) || request.MapSHA256 != activeDigest {
		return MoveIntent{}, false, errors.New("move owner, placement digest or destination dictionary does not match")
	}
	final, pending := "staged-"+request.ID, "pending-"+request.ID
	dir, published, err := openMoveOperation(moves, final, pending)
	if err != nil {
		return MoveIntent{}, false, err
	}
	defer dir.Close()
	reach := func(step moveBoundary) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if boundary != nil {
			return boundary(step)
		}
		return nil
	}
	if err := pinMoveRequest(dir, request, published); err != nil {
		return MoveIntent{}, false, err
	}
	if err := reach(moveRequestPinned); err != nil {
		return MoveIntent{}, false, err
	}
	payload, err := prepare(dir.Name(), published)
	if err != nil {
		return MoveIntent{}, false, err
	}
	if err := reach(movePayloadWritten); err != nil {
		return MoveIntent{}, false, err
	}
	if payload.Format == "" || payload.Parts < 1 || payload.Files < payload.Parts {
		return MoveIntent{}, false, errors.New("invalid move payload inventory")
	}
	reserved, err := readMoveReservations(moves, binding)
	if err != nil {
		return MoveIntent{}, false, err
	}
	names, err := a.owner.Remap(ctx, payload.Keys, payload.Source, reserved)
	if err != nil {
		return MoveIntent{}, false, err
	}
	intent := MoveIntent{moveVersion, wantOwner, request, payload.Format, payload.Parts, payload.Files, names}
	if published {
		got, err := readMoveRecord[MoveIntent](dir, "intent.json")
		if err != nil {
			return MoveIntent{}, false, err
		}
		if got.Version != intent.Version || got.Owner != intent.Owner || got.Request != intent.Request ||
			got.Format != intent.Format || got.Parts != intent.Parts || got.Files != intent.Files || !slices.Equal(got.Names, intent.Names) {
			return MoveIntent{}, false, errors.New("published move intent differs from the verified copy")
		}
		return intent, false, syncMoveDir(moves)
	}
	if err := writeMoveRecord(dir, "intent.json", intent); err != nil {
		return MoveIntent{}, false, err
	}
	if err := reach(moveIntentWritten); err != nil {
		return MoveIntent{}, false, err
	}
	if err := moves.Rename(pending, final); err != nil {
		return MoveIntent{}, false, err
	}
	if err := reach(movePublished); err != nil {
		return MoveIntent{}, false, err
	}
	return intent, true, syncMoveDir(moves)
}

func openMoveDir(root *os.Root, name string, create bool) (*os.Root, error) {
	if create {
		err := root.Mkdir(name, 0700)
		if err == nil {
			err = syncMoveDir(root)
		}
		if err != nil && !errors.Is(err, os.ErrExist) {
			return nil, err
		}
	}
	st, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !st.IsDir() {
		return nil, fmt.Errorf("move path %q must be a directory", name)
	}
	return root.OpenRoot(name)
}

func openMoveOperation(moves *os.Root, final, pending string) (*os.Root, bool, error) {
	dir, err := openMoveDir(moves, final, false)
	if !errors.Is(err, os.ErrNotExist) {
		return dir, true, err
	}
	dir, err = openMoveDir(moves, pending, true)
	return dir, false, err
}

func pinMoveRequest(dir *os.Root, want MoveRequest, published bool) error {
	current, err := readMoveRecord[MoveRequest](dir, "request.json")
	if errors.Is(err, os.ErrNotExist) && !published {
		return writeMoveRecord(dir, "request.json", want)
	}
	if err != nil {
		return err
	}
	if current != want {
		return errors.New("move ID is already pinned to another request")
	}
	return nil
}

func readMoveReservations(moves *os.Root, owner moveOwnerRecord) ([]movecatalog.MoveName, error) {
	entries, err := fs.ReadDir(moves.FS(), ".")
	if err != nil {
		return nil, err
	}
	var names []movecatalog.MoveName
	for _, entry := range entries {
		id, staged := strings.CutPrefix(entry.Name(), "staged-")
		if !staged {
			continue
		}
		if !entry.IsDir() || !moveID.MatchString(id) {
			return nil, errors.New("invalid staged move directory")
		}
		intent, err := readMoveRecord[MoveIntent](moves, entry.Name()+"/intent.json")
		if err != nil {
			return nil, err
		}
		if intent.Version != moveVersion || !sameOwner(intent.Owner, owner) || intent.Request.ID != id ||
			intent.Request.Destination != owner.Destination || intent.Request.MapSHA256 != intent.Owner.MapSHA256 ||
			!intent.Request.valid() || len(intent.Names) == 0 {
			return nil, fmt.Errorf("invalid or unsupported move record for %q", id)
		}
		names = append(names, intent.Names...)
	}
	return names, nil
}

// Discard removes only a pre-adoption operation. Renaming a published intent
// out of the reservation inventory makes interruption during removal safe.
func (a *MoveAdmin) Discard(id string) (bool, error) {
	if !moveID.MatchString(id) {
		return false, errors.New("invalid move ID")
	}
	moves, err := openMoveDir(a.root, moveDirectory, false)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer moves.Close()
	current, err := currentAdoption(moves)
	if err != nil {
		return false, err
	}
	if _, found, err := findAdoption(moves, current, id); found || err != nil {
		return false, errors.Join(errors.New("cannot discard a committed move"), err)
	}
	for _, name := range []string{"applying-" + id, generationName(id)} {
		if err := moves.RemoveAll(name); err != nil {
			return false, err
		}
	}
	final, pending := "staged-"+id, "pending-"+id
	if _, err := moves.Lstat(final); err == nil {
		dir, err := openMoveDir(moves, final, false)
		if err != nil {
			return false, err
		}
		record, err := readMoveRecord[MoveIntent](dir, "intent.json")
		if err = errors.Join(err, dir.Close()); err != nil {
			return false, err
		}
		if record.Version != moveVersion || record.Request.ID != id {
			return false, errors.New("cannot discard unsupported move record")
		}
		if err := moves.Rename(final, pending); err != nil {
			return false, err
		}
		if err := syncMoveDir(moves); err != nil {
			return false, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	st, err := moves.Lstat(pending)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !st.IsDir() {
		return false, errors.New("invalid pending move directory")
	}
	if err := moves.RemoveAll(pending); err != nil {
		return false, err
	}
	return true, syncMoveDir(moves)
}
