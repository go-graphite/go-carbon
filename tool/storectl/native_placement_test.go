package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2convert"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2placement"
)

func requirePlacement(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestPlacementReadOnly(t *testing.T) {
	base := t.TempDir()
	root := placementOwner(t, base, []string{"tenant.public.z", "tenant.public.a", "tenant.private.secret"})
	input := filepath.Join(base, "inputs")
	requirePlacement(t, os.Mkdir(input, 0700))
	spec := filepath.Join(input, "spec.json")
	const specJSON = `{
		"domain":"fixture", "operation":"bootstrap", "span":4096,
		"namespaces":[{"id":"default","prefix":""},{"id":"public","prefix":"tenant.public."},{"id":"private","prefix":"tenant.private."}],
		"replicas":[{"id":"site","slots":["owner"],"producers":[{"producer":"relay","stream":"lane"}]}],
		"stores":[{"id":"owner","write":"owner:2003","read":"owner:8080","copy":"owner:8081"}]
	}`
	requirePlacement(t, os.WriteFile(spec, []byte(specJSON), 0400))
	var mapBytes, digest bytes.Buffer
	requirePlacement(t, placementMain([]string{"derive", "--spec", spec}, &mapBytes))
	requirePlacement(t, placementMain([]string{"derive", "--spec", spec, "--digest-only"}, &digest))
	mapPath := filepath.Join(input, "map.json")
	requirePlacement(t, os.WriteFile(mapPath, mapBytes.Bytes(), 0400))
	doc, err := v2placement.Decode(bytes.NewReader(mapBytes.Bytes()))
	requirePlacement(t, err)
	sel, err := doc.Select("tenant.public.a", "site")
	requirePlacement(t, err)
	authorityPath := filepath.Join(input, "authority.json")
	authority := fmt.Sprintf(`{"group":%q,"replica":"site","store":"owner","claim":"closing","document":%s,"closed_epoch":1,"activations":null}`,
		sel.Group, bytes.TrimSpace(mapBytes.Bytes()))
	requirePlacement(t, os.WriteFile(authorityPath, []byte(authority), 0400))
	bad := filepath.Join(input, "bad-authority.json")
	requirePlacement(t, os.WriteFile(bad, []byte(`{"group":`), 0400))
	lockPlacementFixture(t, root)
	lockPlacementFixture(t, input)
	before := placementFixtureState(t, root, input)

	scope := []string{"--map", mapPath, "--namespace", "public", "--replica", "site", "--expect-digest", strings.TrimSpace(digest.String())}
	inspect := append([]string{"inspect", "--name", "tenant.public.a", "--expect-epoch", "1", "--store", "owner", "--authority", authorityPath}, scope...)
	var output bytes.Buffer
	requirePlacement(t, placementMain(inspect, &output))
	var report placementInspection
	requirePlacement(t, json.Unmarshal(output.Bytes(), &report))
	if report.Replica.Writer != "owner" || report.Authority == nil || report.Authority.ClosedEpoch != 1 || report.Authority.FenceDigest != "" {
		t.Fatalf("inspection = %s", &output)
	}
	output.Reset()
	for _, tc := range []struct {
		index             int
		value, diagnostic string
	}{
		{2, "tenant.private.secret", "outside placement namespace"},
		{4, "2", "stale placement"},
		{8, bad, "decode placement authority"},
	} {
		if got := inspect[tc.index]; got == tc.value {
			t.Fatalf("invalid fixture: %q already in %v", got, inspect)
		}
		args := append([]string(nil), inspect...)
		args[tc.index] = tc.value
		err := placementMain(args, &output)
		if err == nil || !strings.Contains(err.Error(), tc.diagnostic) || output.Len() != 0 {
			t.Fatalf("inspection err = %v, output = %s, want %q and no output", err, &output, tc.diagnostic)
		}
		if tc.diagnostic == "stale placement" && !errors.Is(err, v2placement.ErrStaleEpoch) {
			t.Fatalf("expected stale placement error: %v", err)
		}
	}

	var again bytes.Buffer
	requirePlacement(t, placementMain([]string{"derive", "--spec", spec}, &again))
	if !bytes.Equal(mapBytes.Bytes(), again.Bytes()) {
		t.Fatal("derive bytes changed")
	}

	inventory := append([]string{"--store", "owner", "--native-root", root}, scope...)
	requirePlacement(t, inventoryPlacement(t.Context(), inventory, &output))
	again.Reset()
	requirePlacement(t, placementMain(append([]string{"inventory"}, inventory...), &again))
	if !bytes.Equal(output.Bytes(), again.Bytes()) {
		t.Fatal("inventory bytes changed")
	}
	var rows placementInventoryReport
	requirePlacement(t, json.Unmarshal(output.Bytes(), &rows))
	if rows.OutsideScope != 1 || len(rows.Names) != 2 || rows.Names[0].Name != "tenant.public.a" ||
		rows.Names[1].Name != "tenant.public.z" || strings.Contains(output.String(), "secret") {
		t.Fatalf("inventory = %s", &output)
	}
	for _, row := range rows.Names {
		if !row.WriteOwned || !row.Read || !row.CopySource || row.Epoch != 1 {
			t.Fatalf("bad ownership: %+v", row)
		}
	}
	if after := placementFixtureState(t, root, input); !maps.Equal(before, after) {
		t.Fatal("inspection modified its inputs")
	}
}

func TestPlacementPromTenantPrefix(t *testing.T) {
	if placementTenantPrefix("a/b") != "a%2Fb/" || placementTenantPrefix("a%2Fb") != "a%252Fb/" {
		t.Fatal("tenant identities alias")
	}
}

func placementOwner(t *testing.T, base string, names []string) string {
	t.Helper()
	return placementOwnerValue(t, base, names, 1)
}

func placementOwnerValue(t *testing.T, base string, names []string, value float64) string {
	t.Helper()
	now := time.Unix(1_740_000_060, 0)
	source, checkpoint := filepath.Join(base, "source"), filepath.Join(base, "checkpoint")
	store, err := chunkstore.Open(source, chunkstore.Options{ExactBlocks: true, Now: func() time.Time { return now }})
	requirePlacement(t, err)
	t.Cleanup(func() {
		if store != nil {
			requirePlacement(t, store.Close())
		}
	})
	ret := chunkstore.Retention{Step: 10, Count: 3}
	for _, name := range names {
		_, err := store.CreateFromSnapshot(t.Context(), chunkstore.Snapshot{
			Metadata: chunkstore.Metadata{MetricConfig: chunkstore.MetricConfig{
				Name: name, Retentions: []chunkstore.Retention{ret}, AggregationMethod: chunkstore.Last,
			}},
			Archives: []chunkstore.Archive{{Retention: ret, Points: []chunkstore.Point{{Timestamp: now.Unix() - 10, Value: value}}}},
		})
		requirePlacement(t, err)
	}
	requirePlacement(t, store.Flush())
	requirePlacement(t, store.Checkpoint(checkpoint))
	requirePlacement(t, store.Close())
	store = nil
	plan := v2convert.Plan{
		Version: 1, Group: "example/archive", Part: v2part.PartID{1}, Incarnation: v2part.PartID{2},
		Stream: "fixture", Order: 7, Now: now.Unix(), Names: names,
	}
	entries, err := os.ReadDir(checkpoint)
	requirePlacement(t, err)
	for _, entry := range entries {
		raw, err := os.ReadFile(filepath.Join(checkpoint, entry.Name()))
		requirePlacement(t, err)
		plan.Files = append(plan.Files, v2convert.File{Name: entry.Name(), SHA256: fmt.Sprintf("%x", sha256.Sum256(raw)), Bytes: uint64(len(raw))})
	}
	root, export, dict := filepath.Join(base, "owner"), filepath.Join(base, "export"), filepath.Join(base, "dict")
	_, err = v2convert.ConvertWithKeyPolicy(t.Context(), checkpoint, export, dict, v2convert.DenseLayout, v2convert.PackedKeys, plan, 1<<20)
	requirePlacement(t, err)
	requirePlacement(t, v2core.BootstrapWithKeyPolicy(t.Context(), root, export, dict, v2convert.PackedKeys))
	return root
}

func lockPlacementFixture(t *testing.T, root string) {
	t.Helper()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		mode := fs.FileMode(0400)
		if d.IsDir() {
			mode = 0500
		}
		if err := os.Chmod(path, mode); err != nil {
			return err
		}
		t.Cleanup(func() { requirePlacement(t, os.Chmod(path, mode|0200)) })
		return nil
	})
	requirePlacement(t, err)
}

func placementFixtureState(t *testing.T, roots ...string) map[string]string {
	t.Helper()
	state := make(map[string]string)
	for _, root := range roots {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			state[path] = info.Mode().String()
			if !d.IsDir() {
				raw, err := os.ReadFile(path)
				if err != nil {
					return err
				}
				state[path] += fmt.Sprintf(":%x", sha256.Sum256(raw))
			}
			return nil
		})
		requirePlacement(t, err)
	}
	return state
}
