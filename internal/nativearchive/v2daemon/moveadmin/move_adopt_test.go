package moveadmin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core/movecatalog"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2placement"
)

const adoptSpec = `{
  "domain":"move-test","operation":"bootstrap","span":4096,
  "namespaces":[{"id":"graphite","prefix":""}],
  "replicas":[{"id":"site","slots":["source"],"producers":[{"producer":"producer","stream":"lane"}]}],
  "stores":[{"id":"source","write":"s:1","read":"s:2","copy":"s:3"},{"id":"target","write":"t:1","read":"t:2","copy":"t:3"}]
}`

func adoptFixture(t *testing.T, a *MoveAdmin) (AdoptionPlan, MoveCheck, MoveBuilder) {
	t.Helper()
	before, err := v2placement.Derive(strings.NewReader(adoptSpec))
	require(t, err)
	after, err := v2placement.Derive(strings.NewReader(adoptSpec))
	require(t, err)
	request := moveTestRequest("adopt")
	request.MapSHA256 = before.Digest()
	_, err = a.Bind(request.Destination, request.MapSHA256)
	require(t, err)
	check := func(_ context.Context, dir *os.Root, _ MoveIntent) (MovePayload, error) {
		payload, err := moveTestPayload(dir.Name(), true)
		if err != nil {
			return payload, err
		}
		selected, err := before.Select(payload.Keys[0].Name, "site")
		payload.Keys[0] = movecatalog.MoveKey{Name: payload.Keys[0].Name, Group: selected.Group, VShard: selected.VShard, Epoch: selected.Replica.Epoch}
		return payload, err
	}
	intent, _, err := a.Stage(t.Context(), request, func(dir string, published bool) (MovePayload, error) {
		_, err := moveTestPayload(dir, published)
		if err != nil {
			return MovePayload{}, err
		}
		r, err := os.OpenRoot(dir)
		if err != nil {
			return MovePayload{}, err
		}
		defer r.Close()
		return check(t.Context(), r, MoveIntent{})
	})
	require(t, err)
	after.Revision, after.Predecessor, after.Operation = 2, before.Digest(), request.ID
	group := intent.Names[0].Group
	old, err := before.Lookup(group, "site")
	require(t, err)
	for _, g := range after.Groups {
		if g.Selector.GroupID() == group {
			r := &g.Replicas[0]
			r.Epoch, r.Writer = 2, request.Destination
			r.Read = append(r.Read, r.Writer)
		}
	}
	roots := v2placement.Roots{Parts: request.SnapshotSHA256, Catalog: request.SnapshotSHA256,
		Policy: request.SnapshotSHA256, Tombstones: request.SnapshotSHA256}
	frontier := v2placement.Frontier{{Owner: "fixture", Cursor: 4}}
	fence := v2placement.Fence{Group: group, Replica: "site", Store: old.Writer, Epoch: old.Epoch, MapDigest: before.Digest(),
		Operation: request.ID, WriterSet: adoptionDigest(old.Producers), Frontier: frontier, Roots: roots,
		Ends: []v2placement.EndMarker{{Lane: old.Producers[0], Final: 4, Durable: 4}}}
	coverage := v2placement.Coverage{Group: group, Replica: "site", Store: request.Destination, Epoch: 2, MapDigest: after.Digest(),
		Operation: request.ID, FenceDigest: fence.Digest(), Frontier: frontier, Roots: roots, Required: old.Required}
	plan := AdoptionPlan{ID: request.ID, IntentSHA: adoptionDigest(intent), Replica: "site", Before: before, After: after,
		Activations: []v2placement.Activation{{Fence: fence, Coverage: coverage}}}
	build := func(_ context.Context, _ MoveIntent, _, _, _, dest string) (bool, bool, error) {
		path := filepath.Join(dest, "graphite")
		if err := os.Mkdir(path, 0700); err != nil {
			return false, false, err
		}
		return true, false, os.WriteFile(filepath.Join(path, "value"), []byte("new"), 0600)
	}
	return plan, check, build
}

func TestAdoptStopsAndPublishesOneGeneration(t *testing.T) {
	for _, step := range []moveBoundary{"verified", "prepared", "generation", "published"} {
		t.Run(string(step), func(t *testing.T) {
			root := createArchive(t)
			a, err := OpenMoveAdmin(t.Context(), root)
			require(t, err)
			plan, check, build := adoptFixture(t, a)
			bad := plan
			bad.Activations = slices.Clone(plan.Activations)
			bad.Activations[0].Coverage.Epoch = 1
			if _, _, err := a.Adopt(t.Context(), bad, check, build); err == nil {
				t.Fatal("accepted a stale successor epoch")
			}

			moves, err := openMoveDir(a.root, moveDirectory, false)
			require(t, err)
			defer moves.Close()
			reads := make(chan bool)
			results := make(chan error)
			defer close(reads)
			go func() {
				for after := range reads {
					view, err := currentAdoption(moves)
					if err == nil && after {
						data, readErr := moves.ReadFile(view.Graphite + "/value")
						placement, decodeErr := readMoveRecord[v2placement.Document](moves, generationName(view.Intent.Request.ID)+"/placement.json")
						if readErr != nil || decodeErr != nil || string(data) != "new" || view.PlacementSHA256 != placement.Digest() ||
							view.PlacementSHA256 != plan.After.Digest() {
							err = errors.Join(fmt.Errorf("partial committed read: %s", data), readErr, decodeErr)
						}
					} else if err == nil && view.Version != 0 {
						err = errors.New("generation visible before publication")
					}
					results <- err
				}
			}()
			read := func(after bool) error {
				reads <- after
				return <-results
			}
			require(t, read(false))
			stop := errors.New("simulated stop")
			_, _, err = a.adopt(t.Context(), plan, check, build, func(at moveBoundary) error {
				if err := read(at == "published"); err != nil {
					return err
				}
				if at == step {
					return stop
				}
				return nil
			})
			if !errors.Is(err, stop) {
				t.Fatalf("adoption did not stop at %s: %v", step, err)
			}
			require(t, a.Close())
			a, err = OpenMoveAdmin(t.Context(), root)
			require(t, err)
			defer a.Close()
			got, installed, err := a.Adopt(t.Context(), plan, check, build)
			require(t, err)
			if installed == (step == "published") {
				t.Fatalf("wrong publication result after %s: %t", step, installed)
			}
			r := plan.Activations[0].Coverage
			after, err := plan.After.Lookup(r.Group, r.Replica)
			require(t, err)
			if after.Epoch != 2 || after.Writer != "target" || got.PlacementSHA256 != plan.After.Digest() {
				t.Fatalf("wrong epoch advance: %+v", after)
			}
			require(t, read(true))
			_, installed, err = a.Adopt(t.Context(), plan, check, build)
			require(t, err)
			if installed {
				t.Fatal("retry advanced the current generation")
			}
		})
	}
}
