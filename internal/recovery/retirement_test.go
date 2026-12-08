package recovery

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func retirementFixture(t *testing.T) (string, string, retirementRecord) {
	t.Helper()
	dir, root := bundleFixture(t)
	manifest, err := loadManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	store, device, inode, err := rootIdentity(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tail := TailName(manifest.WAL.Name)
	if err := os.WriteFile(filepath.Join(dir, tail), nil, 0600); err != nil {
		t.Fatal(err)
	}
	return dir, root, retirementRecord{
		Store: store, Device: device, Inode: inode,
		Cache: manifest.Cache.Name, WAL: manifest.WAL.Name, Index: manifest.Index.Name,
		Tails: []string{tail},
	}
}

func requireRetirementFiles(t *testing.T, dir string, present bool, names ...string) {
	t.Helper()
	for _, name := range names {
		_, err := os.Stat(filepath.Join(dir, name))
		if present && err != nil || !present && !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s present = %t, stat: %v", name, present, err)
		}
	}
}

func TestFinishRetirementSyncsVisibleRecordBeforeUnlink(t *testing.T) {
	dir, root, record := retirementFixture(t)
	sources := []string{record.Cache, record.WAL, record.Index, record.Tails[0]}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(dir, ".pending-manifest-interrupted")
	if err := os.WriteFile(temp, raw, 0600); err != nil {
		t.Fatal(err)
	}

	// Before the rename, the checkpoint can still be opened and replayed.
	if err := FinishRetirement(dir, record.Store); err != nil {
		t.Fatal(err)
	}
	bundle, err := OpenBundle(dir, root)
	if err != nil {
		t.Fatal(err)
	}
	defer bundle.Close()
	requireRetirementFiles(t, dir, true, sources...)

	// Model a visible rename whose directory sync has yet to complete.
	if err := os.Rename(temp, filepath.Join(dir, retiringManifestName)); err != nil {
		t.Fatal(err)
	}
	syncErr := errors.New("retirement record directory not synced")
	if err := finishRetirement(dir, record.Store, func(string) error { return syncErr }); !errors.Is(err, syncErr) {
		t.Fatalf("finish retirement returned %v, want %v", err, syncErr)
	}
	requireRetirementFiles(t, dir, true, sources...)
	if err := FinishRetirement(dir, record.Store); err != nil {
		t.Fatal(err)
	}
	requireRetirementFiles(t, dir, false, sources...)
	requireRetirementFiles(t, dir, false, retiringManifestName)
	if err := FinishRetirement(dir, record.Store); err != nil {
		t.Fatal(err)
	}
}

func TestFinishRetirementResumesPartialCleanup(t *testing.T) {
	dir, _, record := retirementFixture(t)
	first := record.Tails[0]
	second := first + ".capture-00.tail.bin"
	record.Tails = append(record.Tails, second)
	unlisted := first + ".capture-01.tail.bin"
	if err := os.WriteFile(filepath.Join(dir, unlisted), nil, 0600); err != nil {
		t.Fatal(err)
	}
	blocked := filepath.Join(dir, second)
	if err := os.Mkdir(blocked, 0700); err != nil {
		t.Fatal(err)
	}
	blocker := filepath.Join(blocked, "block-unlink")
	if err := os.WriteFile(blocker, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := publishRecord(dir, retiringManifestName, record); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{record.Cache, record.WAL, record.Index} {
		if err := os.Remove(filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}

	// The first restart can unlink one tail and stop before removing the
	// rest. The second restart still has the record, even without the pair.
	if err := FinishRetirement(dir, record.Store); err == nil {
		t.Fatal("expected interrupted cleanup")
	}
	requireRetirementFiles(t, dir, true, second, unlisted, retiringManifestName)
	requireRetirementFiles(t, dir, false, first)
	for _, path := range []string{blocker, blocked} {
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(blocked, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := FinishRetirement(dir, record.Store); err != nil {
		t.Fatal(err)
	}
	requireRetirementFiles(t, dir, false, second, retiringManifestName)
	requireRetirementFiles(t, dir, true, unlisted)
}

func TestFinishRetirementKeepsNewerGeneration(t *testing.T) {
	dir, root, record := retirementFixture(t)
	manifest, err := loadManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	storeRoot := record.Store
	if err := publishRecord(dir, retiringManifestName, record); err != nil {
		t.Fatal(err)
	}
	tail := record.Tails[0]
	// A later stop may already have published a new checkpoint while the
	// previous retirement record still names its own generation.
	next := manifest
	next.Cache.Name = "cache.456.4567.bin"
	next.WAL.Name = "input.456.4567.bin"
	next.Index.Name = ".pending-index-456.bin"
	for _, files := range [][2]string{
		{manifest.Cache.Name, next.Cache.Name},
		{manifest.WAL.Name, next.WAL.Name},
		{manifest.Index.Name, next.Index.Name},
		{tail, TailName(next.WAL.Name)},
	} {
		if err := os.Link(filepath.Join(dir, files[0]), filepath.Join(dir, files[1])); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Remove(filepath.Join(dir, manifest.Cache.Name)); err != nil {
		t.Fatal(err)
	}
	if err := Publish(dir, root, next.Cache, next.WAL, next.Index, next.ReadIndexID); err != nil {
		t.Fatal(err)
	}

	if err := FinishRetirement(dir, root); err == nil {
		t.Fatal("retirement accepted a different store root")
	}
	if _, err := os.Stat(filepath.Join(dir, tail)); err != nil {
		t.Fatal("retirement touched another store's tail", err)
	}
	for range 2 {
		if err := FinishRetirement(dir, storeRoot); err != nil {
			t.Fatal(err)
		}
	}
	requireRetirementFiles(t, dir, false, retiringManifestName, manifest.Cache.Name, manifest.WAL.Name, manifest.Index.Name, tail)
	for _, name := range []string{next.Cache.Name, next.WAL.Name, next.Index.Name, TailName(next.WAL.Name)} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("new generation %s: %v", name, err)
		}
	}
	bundle, err := OpenBundle(dir, root)
	if err != nil {
		t.Fatal("new checkpoint did not open", err)
	}
	defer bundle.Close()
	if bundle.manifest.WAL.Name != next.WAL.Name {
		t.Fatal("new manifest changed", bundle.manifest.WAL.Name)
	}
}
