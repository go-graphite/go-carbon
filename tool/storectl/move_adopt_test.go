package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon/moveadmin"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2placement"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2read"
)

func TestMoveApplyGraphite(t *testing.T) {
	f := createMoveFixtureValue(t, 9)
	f.bind(t)
	requirePlacement(t, moveMain(f.args(), &bytes.Buffer{}))
	staged := filepath.Join(f.dest, "moves", "staged-m1")
	args, after := moveAdoptFixtureArgs(t, f, staged)
	apply := append([]string{"apply"}, args...)
	verify := append([]string{"verify"}, args...)
	var out bytes.Buffer
	reject := func(args []string, expected string) {
		t.Helper()
		err := moveMain(args, &out)
		if err == nil || !strings.Contains(err.Error(), expected) {
			t.Fatalf("want %q, got %v", expected, err)
		}
	}
	reject(verify, "not committed")
	reject(append(slices.Clone(apply), "--expect-epoch", "2"), "epoch")
	reject(append(slices.Clone(apply), "--expect-digest", strings.Repeat("0", 64)), "placement")
	for _, tc := range []struct{ file, diagnostic string }{
		{"intent.json", "intent differs"},
		{"snapshot.json", "snapshot receipt digest changed"},
		{"placement.json", "placement receipt differs"},
		{"store/restart.lock", "changed type or size"},
	} {
		path := filepath.Join(staged, tc.file)
		raw, err := os.ReadFile(path)
		requirePlacement(t, err)
		tampered := append(bytes.Clone(raw), ' ')
		if tc.file == "intent.json" {
			tampered = bytes.Replace(raw, []byte(`"parts":`), []byte(`"parts":0,"files":1,"parts":`), 1)
			tampered = bytes.Replace(tampered, []byte(`"version":1`), []byte(`"version":2`), 1)
		}
		requirePlacement(t, os.WriteFile(path, tampered, 0600))
		reject(apply, tc.diagnostic)
		requirePlacement(t, os.WriteFile(path, raw, 0600))
	}
	original := placementFixtureState(t, filepath.Join(f.dest, "owner-000"))
	requirePlacement(t, moveMain(apply, &out))
	var first struct {
		Installed bool
		Receipt   moveadmin.Adoption
	}
	requirePlacement(t, json.Unmarshal(out.Bytes(), &first))
	if !first.Installed || first.Receipt.PlacementSHA256 != after.Digest() {
		t.Fatalf("wrong first publication: %+v", first)
	}
	graph, err := moveadmin.ReadGraphiteRoot(f.dest)
	requirePlacement(t, err)
	owner, err := v2core.OpenReadOnly(t.Context(), graph)
	requirePlacement(t, err)
	reader, err := v2read.New(t.Context(), owner)
	requirePlacement(t, err)
	const now = 1_740_000_060
	for i, name := range f.names {
		s, err := reader.Fetch(t.Context(), name, now-20, now, now)
		requirePlacement(t, err)
		want := float64(1)
		if i == 0 {
			want = 9
		}
		if s == nil || len(s.Values) == 0 || s.Values[0] != want {
			t.Fatalf("%s: got %+v, want %g", name, s, want)
		}
	}
	requirePlacement(t, reader.Close())
	requirePlacement(t, owner.Close())
	out.Reset()
	requirePlacement(t, moveMain(verify, &out))
	out.Reset()
	requirePlacement(t, moveMain(apply, &out))
	if !bytes.Contains(out.Bytes(), []byte(`"installed":false`)) ||
		!maps.Equal(original, placementFixtureState(t, filepath.Join(f.dest, "owner-000"))) {
		t.Fatalf("retry modified original catalog or published again: %s", out.Bytes())
	}
	reject(f.args(), "placement digest")
	reject([]string{"discard", "--root", f.dest, "--id", "m1"}, "committed move")

	path := filepath.Join(f.dest, "moves", "current", "placement.json")
	requirePlacement(t, os.WriteFile(path, []byte("{}"), 0600))
	reject(verify, "placement digest differs")
}

func moveAdoptFixtureArgs(t *testing.T, f moveFixture, staged string) ([]string, v2placement.Document) {
	t.Helper()
	intentRaw, err := os.ReadFile(filepath.Join(staged, "intent.json"))
	requirePlacement(t, err)
	var intent moveadmin.MoveIntent
	requirePlacement(t, json.Unmarshal(intentRaw, &intent))
	var place partPlacement
	raw, err := os.ReadFile(filepath.Join(staged, "placement.json"))
	requirePlacement(t, err)
	requirePlacement(t, json.Unmarshal(raw, &place))
	before, err := readPlacementFile(f.placement, v2placement.Decode)
	requirePlacement(t, err)
	after, err := readPlacementFile(f.placement, v2placement.Decode)
	requirePlacement(t, err)
	after.Revision, after.Predecessor, after.Operation = before.Revision+1, before.Digest(), intent.Request.ID
	groups := make(map[string]bool)
	for _, name := range intent.Names {
		groups[name.Group] = true
	}
	var receipts []v2placement.Activation
	for _, group := range after.Groups {
		id := group.Selector.GroupID()
		if !groups[id] {
			continue
		}
		for i, r := range group.Replicas {
			if r.ID != place.Replica {
				continue
			}
			var ends []v2placement.EndMarker
			for _, lane := range r.Producers {
				ends = append(ends, v2placement.EndMarker{Lane: lane})
			}
			frontier := v2placement.Frontier{{Owner: "fixture"}}
			roots := v2placement.Roots{Parts: f.snapshot, Catalog: f.snapshot, Policy: f.snapshot, Tombstones: f.snapshot}
			producers, err := json.Marshal(r.Producers)
			requirePlacement(t, err)
			fence := v2placement.Fence{Group: id, Replica: r.ID, Store: r.Writer, Epoch: r.Epoch,
				MapDigest: f.digest, Operation: after.Operation, WriterSet: partDigest(producers), Ends: ends, Frontier: frontier, Roots: roots}
			r.Epoch++
			r.Writer = intent.Request.Destination
			if !slices.Contains(r.Read, r.Writer) {
				r.Read = append(r.Read, r.Writer)
			}
			group.Replicas[i] = r
			receipts = append(receipts, v2placement.Activation{Fence: fence, Coverage: v2placement.Coverage{
				Group: id, Replica: r.ID, Store: r.Writer, Epoch: r.Epoch, Operation: after.Operation, Frontier: frontier,
				Roots: roots, Required: r.Required, FenceDigest: fence.Digest(),
			}})
		}
	}
	if len(receipts) != len(groups) {
		t.Fatal(errors.New("test activation did not cover all groups"))
	}
	for i := range receipts {
		receipts[i].Coverage.MapDigest = after.Digest()
	}
	tmp := t.TempDir()
	write := func(name string, value any) string {
		t.Helper()
		raw, err := json.Marshal(value)
		requirePlacement(t, err)
		path := filepath.Join(tmp, name)
		requirePlacement(t, os.WriteFile(path, raw, 0600))
		return path
	}
	return []string{"--root", f.dest, "--id", intent.Request.ID, "--map", f.placement, "--expect-digest", f.digest,
		"--next-map", write("next", after), "--activations", write("activations", receipts), "--expect-intent", partDigest(intentRaw),
		"--namespace", place.Namespace, "--replica", place.Replica}, after
}
