package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core/movecatalog"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon/moveadmin"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2placement"
	"github.com/go-graphite/go-carbon/internal/partsformat"
)

type moveFixture struct {
	source, dest, copy, placement, digest, snapshot string
	names                                           []string
}

func createMoveFixture(t *testing.T) moveFixture {
	t.Helper()
	return createMoveFixtureValue(t, 1)
}

func createMoveFixtureValue(t *testing.T, value float64) moveFixture {
	t.Helper()
	return createMoveFixtureMatching(t, value, nil)
}

func createMoveFixtureMatching(t *testing.T, value float64, accept func(string) bool) moveFixture {
	t.Helper()
	// Three names sharing a physical shard force source/destination local ID
	// differences and exercise allocation beside occupied destination IDs.
	var names []string
	want := partsformat.Route("metric.move")
	for i := 0; len(names) < 3; i++ {
		name := fmt.Sprintf("metric.move.%06d", i)
		if partsformat.Route(partsformat.ID(name)) == want && (accept == nil || accept(name)) {
			names = append(names, name)
		}
	}
	src := placementOwnerValue(t, t.TempDir(), names[:2], value)
	dst := placementOwner(t, t.TempDir(), names[1:])
	source, err := openPartSource(t.Context(), src, "")
	requirePlacement(t, err)
	defer source.root.Close()
	server := httptest.NewServer(source.handler(""))
	defer server.Close()
	copyDir := filepath.Join(t.TempDir(), "copy")
	result, err := partTestCopy(t, server, copyDir, 4)
	requirePlacement(t, err)
	doc, err := v2placement.Derive(strings.NewReader(partTestSpec))
	requirePlacement(t, err)
	mapPath := filepath.Join(t.TempDir(), "map.json")
	raw, err := json.Marshal(doc)
	requirePlacement(t, err)
	requirePlacement(t, os.WriteFile(mapPath, raw, 0600))
	return moveFixture{src, dst, copyDir, mapPath, doc.Digest(), result.Snapshot, names}
}

func (f moveFixture) bind(t *testing.T) {
	t.Helper()
	var out bytes.Buffer
	requirePlacement(t, moveMain([]string{"bind", "--root", f.dest, "--map", f.placement, "--expect-digest", f.digest,
		"--destination", "target"}, &out))
}

func (f moveFixture) args() []string {
	return []string{"stage", "--root", f.dest, "--copy", f.copy, "--map", f.placement, "--expect-digest", f.digest,
		"--destination", "target", "--expect-snapshot", f.snapshot, "--id", "m1", "--namespace", "graphite", "--replica", "site"}
}

func TestMoveStageVerifiedCopy(t *testing.T) {
	f := createMoveFixture(t)
	f.bind(t)
	active := filepath.Join(f.dest, "owner-000")
	original := placementFixtureState(t, active)
	copyState := placementFixtureState(t, f.copy)
	var before, after bytes.Buffer
	requirePlacement(t, scanNativeRows(t.Context(), f.dest, false, &before))
	srcNames, _, err := movecatalog.ReadMoveDictionary(t.Context(), f.source)
	requirePlacement(t, err)
	dstNames, _, err := movecatalog.ReadMoveDictionary(t.Context(), f.dest)
	requirePlacement(t, err)

	type result struct {
		Installed bool                 `json:"installed"`
		Intent    moveadmin.MoveIntent `json:"intent"`
	}
	run := func() result {
		t.Helper()
		var out bytes.Buffer
		requirePlacement(t, moveMain(f.args(), &out))
		var got result
		requirePlacement(t, json.Unmarshal(out.Bytes(), &got))
		return got
	}
	got := run()
	stageDir := filepath.Join(f.dest, "moves", "staged-m1")
	staged := placementFixtureState(t, stageDir)
	retry := run()
	if !got.Installed || retry.Installed || !slices.Equal(got.Intent.Names, retry.Intent.Names) ||
		!maps.Equal(staged, placementFixtureState(t, stageDir)) {
		t.Fatal("completed retry altered intent or payload")
	}
	raw, err := os.ReadFile(filepath.Join(f.copy, "complete", "placement.json"))
	requirePlacement(t, err)
	var placement partPlacement
	requirePlacement(t, json.Unmarshal(raw, &placement))
	if len(got.Intent.Names) != len(placement.Keys) || len(placement.Keys) != 2 {
		t.Fatalf("unexpected key counts: %v / %v", got.Intent.Names, placement.Keys)
	}
	for i, binding := range got.Intent.Names {
		if binding.MoveKey != movecatalog.MoveKey(placement.Keys[i]) || binding.MoveSource != srcNames[binding.Name] {
			t.Fatalf("key %d changed across remap: %+v", i, binding)
		}
	}
	newName, shared := got.Intent.Names[0], got.Intent.Names[1]
	if shared.DestinationID != dstNames[shared.Name].ID || shared.DestinationID == shared.ID ||
		newName.DestinationID == dstNames[f.names[2]].ID || newName.DestinationID == shared.DestinationID ||
		newName.DestinationID == newName.ID {
		t.Fatalf("collision was not remapped: %+v %+v", newName, shared)
	}
	requirePlacement(t, scanNativeRows(t.Context(), f.dest, false, &after))
	if !bytes.Equal(before.Bytes(), after.Bytes()) || before.Len() == 0 ||
		!maps.Equal(original, placementFixtureState(t, active)) || !maps.Equal(copyState, placementFixtureState(t, f.copy)) {
		t.Fatal("staging changed existing reads, the active catalog, or the source copy")
	}
	// A completed stage still refuses damaged payloads on retry.
	broken := filepath.Join(stageDir, "store", "restart.lock")
	requirePlacement(t, os.WriteFile(broken, []byte{1}, 0600))
	if err := moveMain(f.args(), &after); err == nil {
		t.Fatal("accepted a damaged staged file")
	}
}

func TestMoveStageRefusesStaleOrDamagedCopy(t *testing.T) {
	f := createMoveFixture(t)
	f.bind(t)
	reject := func(args []string, diagnostic string) {
		t.Helper()
		var out bytes.Buffer
		if err := moveMain(args, &out); err == nil || !strings.Contains(err.Error(), diagnostic) {
			t.Fatalf("want %q, got %v", diagnostic, err)
		}
		if _, err := os.Stat(filepath.Join(f.dest, "moves", "staged-m1")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("invalid input published an intent: %v", err)
		}
	}
	reject(append(f.args(), "--expect-epoch", "2"), "epoch")
	reject(append(f.args(), "--expect-digest", strings.Repeat("0", 64)), "placement")
	reject(append(f.args(), "--expect-snapshot", strings.Repeat("0", 64)), "snapshot digest")
	receiptPath := filepath.Join(f.copy, "complete", "placement.json")
	raw, err := os.ReadFile(receiptPath)
	requirePlacement(t, err)
	wrongEpoch := bytes.Replace(raw, []byte(`"write_epoch":1`), []byte(`"write_epoch":2`), 1)
	requirePlacement(t, os.WriteFile(receiptPath, wrongEpoch, 0600))
	reject(f.args(), "placement receipt differs")
	requirePlacement(t, os.WriteFile(receiptPath, raw, 0600))

	file := filepath.Join(f.copy, "complete", "store", "restart.lock")
	requirePlacement(t, os.WriteFile(file, []byte{1}, 0600))
	reject(f.args(), "changed type or size")
	requirePlacement(t, os.Truncate(file, 0))

	// A matching digest in the caller's flags and receipt cannot override
	// the local binding, even when both receipts describe a valid snapshot.
	f.dest = placementOwner(t, t.TempDir(), f.names[1:])
	var out bytes.Buffer
	requirePlacement(t, moveMain([]string{"bind", "--root", f.dest, "--map", f.placement, "--expect-digest", f.digest,
		"--destination", "source"}, &out))
	reject(f.args(), "destination dictionary does not match")
}
