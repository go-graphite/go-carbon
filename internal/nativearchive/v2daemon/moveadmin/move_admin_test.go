package moveadmin

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2convert"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core/movecatalog"
)

func moveTestRequest(id string) MoveRequest {
	return MoveRequest{id, "target", strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)}
}

func moveTestPayload(dir string, published bool) (MovePayload, error) {
	file := filepath.Join(dir, "part")
	if !published {
		if err := os.WriteFile(file, []byte("verified payload"), 0600); err != nil {
			return MovePayload{}, err
		}
	}
	b, err := os.ReadFile(file)
	if err != nil || !bytes.Equal(b, []byte("verified payload")) {
		return MovePayload{}, errors.Join(errors.New("unexpected payload"), err)
	}
	const name = "fixture.copied"
	k := movecatalog.MoveKey{Name: name, Group: "graphite/0", VShard: uint32(partsformat.Route(name)), Epoch: 1}
	return MovePayload{"test", 1, 1, []movecatalog.MoveKey{k}, map[string]movecatalog.MoveSource{name: {}}}, nil
}

func TestMoveStageCrashBoundaries(t *testing.T) {
	root := createArchive(t)
	a, err := OpenMoveAdmin(t.Context(), root)
	require(t, err)
	created, err := a.Bind("target", moveTestRequest("unused").MapSHA256)
	require(t, err)
	if !created {
		t.Fatal("initial owner binding was not created")
	}
	if writer, err := v2core.OpenWriter(t.Context(), root); !errors.Is(err, syscall.EWOULDBLOCK) {
		if writer != nil {
			require(t, writer.Close())
		}
		t.Fatalf("move admin did not acquire the writer lock: %v", err)
	}
	require(t, a.Close())

	for _, step := range []moveBoundary{moveRequestPinned, movePayloadWritten, moveIntentWritten, movePublished} {
		t.Run(string(step), func(t *testing.T) {
			moveTestKillChild(t, root, step)
			final := filepath.Join(root, "moves", "staged-"+string(step))
			_, err := os.Stat(final)
			if step == movePublished {
				require(t, err)
			} else if !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("move became staged before the publication boundary: %v", err)
			}
			a, err := OpenMoveAdmin(t.Context(), root)
			require(t, err)
			defer func() { require(t, a.Close()) }()
			intent, installed, err := a.Stage(t.Context(), moveTestRequest(string(step)), moveTestPayload)
			require(t, err)
			if installed == (step == movePublished) || len(intent.Names) != 1 {
				t.Fatalf("unexpected resume: installed=%v intent=%+v", installed, intent)
			}
			again, installed, err := a.Stage(t.Context(), moveTestRequest(string(step)), moveTestPayload)
			require(t, err)
			if installed || intent.Names[0] != again.Names[0] {
				t.Fatal("retry changed the reservation")
			}
		})
	}
}

func moveTestKillChild(t *testing.T, root string, step moveBoundary) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMoveStageCrashChild$")
	cmd.Env = append(os.Environ(), "TEST_NATIVE_MOVE_ROOT="+root, "TEST_NATIVE_MOVE_STEP="+string(step))
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("move child was not SIGKILLed at %s: %v %s", step, err, out)
	}
}

func TestMoveStageCrashChild(t *testing.T) {
	root, step := os.Getenv("TEST_NATIVE_MOVE_ROOT"), os.Getenv("TEST_NATIVE_MOVE_STEP")
	if root == "" {
		return
	}
	a, err := OpenMoveAdmin(t.Context(), root)
	require(t, err)
	defer func() { require(t, a.Close()) }()
	_, _, err = a.stage(t.Context(), moveTestRequest(step), moveTestPayload, func(reached moveBoundary) error {
		if string(reached) == step {
			return syscall.Kill(os.Getpid(), syscall.SIGKILL)
		}
		return nil
	})
	require(t, err)
	t.Fatalf("stage returned without reaching %s", step)
}

func TestMoveDiscardAbandonedStage(t *testing.T) {
	root := createArchive(t)
	a, err := OpenMoveAdmin(t.Context(), root)
	require(t, err)
	_, err = a.Bind("target", moveTestRequest("payload").MapSHA256)
	require(t, err)
	require(t, a.Close())

	moveTestKillChild(t, root, movePayloadWritten)
	a, err = OpenMoveAdmin(t.Context(), root)
	require(t, err)
	defer func() { require(t, a.Close()) }()
	for _, attempt := range []bool{true, false} {
		removed, err := a.Discard("payload")
		require(t, err)
		if removed != attempt {
			t.Fatalf("discard returned %v, want %v", removed, attempt)
		}
	}
	if _, err := os.Stat(filepath.Join(root, "moves", "pending-payload")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("abandoned payload still exists: %v", err)
	}
	request := moveTestRequest("payload")
	request.SnapshotSHA256 = strings.Repeat("e", 64)
	_, installed, err := a.Stage(context.Background(), request, moveTestPayload)
	require(t, err)
	if !installed {
		t.Fatal("discard did not free the operation ID")
	}
}

func createArchive(t *testing.T) string {
	t.Helper()
	base := t.TempDir()
	path, checkpoint := filepath.Join(base, "writer"), filepath.Join(base, "checkpoint")
	now := time.Unix(1_740_000_060, 0)
	store, err := chunkstore.Open(path, chunkstore.Options{
		ExactBlocks: true, Now: func() time.Time { return now },
	})
	require(t, err)
	const name = "fixture.daemon"
	retention := chunkstore.Retention{Step: 10, Count: 12}
	meta := chunkstore.Metadata{MetricConfig: chunkstore.MetricConfig{
		Name: name, Retentions: []chunkstore.Retention{retention},
		AggregationMethod: chunkstore.Last, XFilesFactor: 0.5,
	}}
	_, err = store.CreateFromSnapshot(t.Context(), chunkstore.Snapshot{
		Metadata: meta, Archives: []chunkstore.Archive{{Retention: retention, Points: []chunkstore.Point{
			{Timestamp: now.Unix() - 10, Value: 1},
		}}},
	})
	require(t, err)
	require(t, store.Flush())
	require(t, store.Checkpoint(checkpoint))
	require(t, store.Close())

	plan := v2convert.Plan{
		Version: 1, Group: "example/archive", Part: v2part.PartID{1}, Incarnation: v2part.PartID{2},
		Stream: "fixture", Order: 7, Now: now.Unix(), Names: []string{name},
	}
	files, err := os.ReadDir(checkpoint)
	require(t, err)
	for _, f := range files {
		raw, err := os.ReadFile(filepath.Join(checkpoint, f.Name()))
		require(t, err)
		plan.Files = append(plan.Files, v2convert.File{
			Name: f.Name(), SHA256: fmt.Sprintf("%x", sha256.Sum256(raw)), Bytes: uint64(len(raw)),
		})
	}
	export, dict, root := filepath.Join(base, "export"), filepath.Join(base, "dict"), filepath.Join(base, "native")
	_, err = v2convert.ConvertWithKeyPolicy(t.Context(), checkpoint, export, dict, v2convert.DenseLayout, v2convert.PackedKeys, plan, 1<<20)
	require(t, err)
	require(t, v2core.BootstrapWithKeyPolicy(t.Context(), root, export, dict, v2convert.PackedKeys))
	return root
}

func require(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
