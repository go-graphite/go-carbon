package moveadmin

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2placement"
	"github.com/go-graphite/go-carbon/internal/v2root"
)

func retirementFixture(t *testing.T, path string, names ...string) (*os.Root, retirementRecord) {
	t.Helper()
	root, err := os.OpenRoot(t.TempDir())
	require(t, err)
	t.Cleanup(func() { require(t, root.Close()) })
	record := retirementRecord{
		Version: moveVersion, ID: "retire", Path: path, Source: "source", Phase: "prepared",
		IntentSHA: strings.Repeat("a", 64), PlacementSHA: strings.Repeat("b", 64),
	}
	for _, name := range names {
		rel := filepath.Join(path, name)
		require(t, root.MkdirAll(filepath.Dir(rel), 0700))
		raw := []byte(name)
		require(t, root.WriteFile(rel, raw, 0600))
		record.Files = append(record.Files, MoveFile{Name: name, Bytes: int64(len(raw)), SHA256: fmt.Sprintf("%x", sha256.Sum256(raw))})
	}
	return root, record
}

func TestRetirementCacheReceipts(t *testing.T) {
	path, err := retirementPath("01M686791EC2TV8FASGT7P15D4")
	require(t, err)
	const part = "part-000000000000-000000000001/"
	root, record := retirementFixture(t, path, "block.json", part+"descriptor.json", part+"index.bin")
	image := record.Files[1].SHA256 + ".mmap"
	for _, name := range []string{image, image + ".verified", "index.sparse", "index.sparse.verified"} {
		require(t, root.WriteFile(filepath.Join(path, part+name), []byte(name), 0600))
	}
	archive, err := root.OpenRoot(path)
	require(t, err)
	defer archive.Close()
	check := func() ([]MoveFile, error) {
		return inspectRetirementFiles(t.Context(), archive, record.Files, false, true, false)
	}
	files, err := check()
	require(t, err)
	if len(files) != 7 {
		t.Fatalf("want canonical files, caches and receipts; got %v", files)
	}
	for _, name := range []string{
		"index.sparse.verified", part + "file.verified",
		part + strings.Repeat("d", 64) + ".mmap", part + strings.Repeat("d", 64) + ".mmap.verified",
	} {
		require(t, archive.WriteFile(name, []byte("unrelated"), 0600))
		if _, err := check(); err == nil {
			t.Fatalf("retirement accepted unverified file %q", name)
		}
		require(t, archive.Remove(name))
	}
	require(t, archive.Remove(part+image))
	if _, err := check(); err == nil {
		t.Fatal("retirement accepted a receipt without its image")
	}
}

func TestRetirementResumeAtDurableBoundaries(t *testing.T) {
	stopped := errors.New("interrupted")
	for _, tc := range []struct {
		action string
		step   moveBoundary
		phase  string
	}{
		{"prepare", "prepared", "prepared"},
		{"commit", "detached", "detached"},
		{"commit", "detach-synced", "detached"},
		{"purge", "delete-record", "purged"},
		{"purge", "first-unlink", "purged"},
		{"purge", "unlinked", "purged"},
		{"purge", "purged", "purged"},
	} {
		t.Run(string(tc.step), func(t *testing.T) {
			root, record := retirementFixture(t, v2root.NativeCatalogDir, "parts/first", "parts/second")
			require(t, root.WriteFile("untouched", []byte("other inventory"), 0600))
			run := func(action string, boundary func(moveBoundary) error) (RetirementProgress, error) {
				return runRetirement(t.Context(), root, action, record, nil, nil, nil, boundary)
			}
			if tc.action != "prepare" {
				_, err := run("prepare", nil)
				require(t, err)
			}
			if tc.action == "purge" {
				_, err := run("commit", nil)
				require(t, err)
			}
			_, err := run(tc.action, func(step moveBoundary) error {
				if step == tc.step {
					return stopped
				}
				return nil
			})
			if !errors.Is(err, stopped) {
				t.Fatalf("wanted interruption at %s: %v", tc.step, err)
			}
			progress, err := run(tc.action, nil)
			require(t, err)
			if progress.Phase != tc.phase {
				t.Fatalf("resume returned %+v, want %s", progress, tc.phase)
			}
			got, err := root.ReadFile("untouched")
			require(t, err)
			if string(got) != "other inventory" {
				t.Fatalf("unrelated inventory changed: %q", got)
			}
		})
	}
}

func newHandback(t *testing.T, plan AdoptionPlan) (v2placement.Document, []v2placement.Activation) {
	t.Helper()
	next, err := v2placement.Derive(strings.NewReader(adoptSpec))
	require(t, err)
	next.Revision, next.Predecessor, next.Operation = 3, plan.After.Digest(), "handback"
	original := plan.Activations[0]
	fence := original.Fence
	fence.Epoch, fence.Store, fence.MapDigest, fence.Operation = original.Coverage.Epoch, original.Coverage.Store, next.Predecessor, next.Operation
	coverage := original.Coverage
	coverage.Store, coverage.Epoch, coverage.Operation, coverage.FenceDigest = original.Fence.Store, 3, next.Operation, fence.Digest()
	for _, group := range next.Groups {
		if group.Selector.GroupID() == fence.Group {
			r := &group.Replicas[0]
			r.Epoch = 3
			r.Read = append(r.Read, fence.Store)
		}
	}
	coverage.MapDigest = next.Digest()
	return next, []v2placement.Activation{{Fence: fence, Coverage: coverage}}
}

func TestRetirementHandbackPlacement(t *testing.T) {
	a, err := OpenMoveAdmin(t.Context(), createArchive(t))
	require(t, err)
	defer a.Close()
	plan, check, build := adoptFixture(t, a)
	source, record := retirementFixture(t, v2root.NativeCatalogDir, "value")
	require(t, source.WriteFile("restart.lock", nil, 0600))
	retire := RetirementPlan{
		AdoptionPlan: plan, SourceRoot: source.Name(), Source: "source",
		SnapshotSHA: plan.Activations[0].Fence.Roots.Parts, Files: record.Files,
	}
	run := func(action string) (RetirementProgress, error) {
		return a.Retire(t.Context(), action, retire, check)
	}
	reject := func(action, reason string) {
		t.Helper()
		if _, err := run(action); err == nil || !strings.Contains(err.Error(), reason) {
			t.Fatalf("wanted refusal containing %q, got %v", reason, err)
		}
	}
	reject("prepare", "current committed adoption")
	_, _, err = a.Adopt(t.Context(), plan, check, build)
	require(t, err)
	retire.Source = "other"
	reject("prepare", "donor's fence")
	retire.Source = "source"
	require(t, source.WriteFile("restart.json", []byte("{}"), 0600))
	reject("prepare", "writable or adopted owner")
	require(t, source.Remove("restart.json"))
	require(t, os.Mkdir(filepath.Join(a.Path(), "moves", "pending-unfinished"), 0700))
	reject("prepare", "unfinished move")
	require(t, os.Remove(filepath.Join(a.Path(), "moves", "pending-unfinished")))
	_, err = run("prepare")
	require(t, err)
	require(t, refuseOverlappingRetirements(source, record.Path, plan.ID))
	if err := refuseOverlappingRetirements(source, record.Path, "other"); err == nil {
		t.Fatal("overlapping journal was accepted")
	}
	_, err = run("commit")
	require(t, err)
	next, evidence := newHandback(t, plan)
	bad := evidence[0]
	bad.Fence.Frontier = v2placement.Frontier{{Owner: "fixture", Cursor: 5}}
	bad.Coverage.Frontier, bad.Coverage.FenceDigest = bad.Fence.Frontier, bad.Fence.Digest()
	retire.Rollback, retire.Handback = &next, []v2placement.Activation{bad}
	reject("rollback", "different durable coverage")
	retire.Handback = evidence

	// Simulate an interruption after the destination reserved the successor.
	moves, err := openMoveDir(a.root, moveDirectory, false)
	require(t, err)
	defer moves.Close()
	current, err := currentAdoption(moves)
	require(t, err)
	require(t, writeMoveRecord(moves, "pending-"+handbackName(current),
		retirementHandback{retire.Source, source.Name(), next, evidence}))
	if _, err := ReadMovePlacement(a.Path()); err == nil {
		t.Fatal("pending rollback exposed a placement while the donor was detached")
	}
	reject("purge", "handback pending")
	for range 2 {
		progress, err := run("rollback")
		require(t, err)
		if progress.Phase != "rolled-back" || progress.PlacementSHA256 != next.Digest() {
			t.Fatalf("rollback did not restore ownership: %+v", progress)
		}
	}
	got, err := ReadMovePlacement(a.Path())
	require(t, err)
	actual, err := got.Lookup(evidence[0].Fence.Group, "site")
	require(t, err)
	if got.Digest() != next.Digest() || actual.Writer != "source" || actual.Epoch != 3 {
		t.Fatalf("routing did not consume the handback: %+v", actual)
	}
	active, err := source.ReadFile(filepath.Join(record.Path, "value"))
	require(t, err)
	if string(active) != "value" {
		t.Fatalf("wrong restored bytes: %q", active)
	}
	stageRequest := moveTestRequest("from-handback")
	if _, _, err := a.Stage(t.Context(), stageRequest, moveTestPayload); err == nil {
		t.Fatal("stage accepted a stale placement")
	}
	stageRequest.MapSHA256 = got.Digest()
	_, _, err = a.Stage(t.Context(), stageRequest, moveTestPayload)
	require(t, err)
}
