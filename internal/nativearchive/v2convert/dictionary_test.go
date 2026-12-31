package v2convert_test

import (
	"bytes"
	"crypto/sha256"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2convert"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2dict"
)

func TestDictionaryConversionPreservesGCP3AndReplaysIDs(t *testing.T) {
	checkpoint, plan, _ := makeCheckpoint(t)
	dir := t.TempDir()
	dictDir := filepath.Join(dir, "names")
	plan.RollupPolicy = v2convert.ClassicClosed
	baseline, err := v2convert.Convert(t.Context(), checkpoint, filepath.Join(dir, "baseline"), plan, 1<<20)
	check(t, err)
	raw, err := os.ReadFile(filepath.Join(dir, "baseline", "receipt.json"))
	check(t, err)
	if bytes.Contains(raw, []byte(`"Dictionary"`)) {
		t.Fatal("default conversion includes the opt-in receipt field")
	}

	// Reserve an earlier ID in one shard to distinguish persistent IDs from
	// indexes into the current selection. The full name remains authoritative.
	name := "test.archive"
	shard := partsformat.Route(partsformat.ID(name))
	dict, err := v2dict.Open(dictDir, v2dict.Options{})
	check(t, err)
	earlier := "test.earlier.974"
	if partsformat.Route(partsformat.ID(earlier)) != shard {
		t.Fatal("fixture names must route to the same shard")
	}
	_, err = dict.Assign(string(plan.Group), shard, earlier)
	check(t, err)
	check(t, dict.Sync())
	check(t, dict.Close())

	first, err := v2convert.ConvertWithDictionary(t.Context(), checkpoint, filepath.Join(dir, "first"), dictDir, plan, 1<<20)
	check(t, err)
	if len(first.Dictionary) != len(plan.Names) || first.Dictionary[0] != (v2convert.DictionaryEntry{Name: name, VShard: shard, ID: 1}) {
		t.Fatalf("unexpected dictionary entries: %+v", first.Dictionary)
	}
	entries := first.Dictionary
	first.Dictionary = nil
	if !reflect.DeepEqual(first, baseline) {
		t.Fatal("opt-in converted files or receipt differ from the default")
	}
	for _, f := range baseline.Files {
		a, err := os.ReadFile(filepath.Join(dir, "baseline", f.Name))
		check(t, err)
		b, err := os.ReadFile(filepath.Join(dir, "first", f.Name))
		check(t, err)
		if !bytes.Equal(a, b) {
			t.Fatalf("changed part bytes in %s", f.Name)
		}
	}

	digest := levelsDigest(t, dictDir)
	slices.Reverse(plan.Names)
	second, err := v2convert.ConvertWithDictionary(t.Context(), checkpoint, filepath.Join(dir, "second"), dictDir, plan, 1<<20)
	check(t, err)
	if !slices.Equal(second.Dictionary, entries) || !slices.Equal(second.Files, baseline.Files) {
		t.Fatal("second invocation changed IDs or sealed rows")
	}
	plan.Names = []string{name}
	plan.Now += 60
	plan.Part[0]++
	snapshot, err := v2convert.ConvertWithDictionary(t.Context(), checkpoint, filepath.Join(dir, "snapshot"), dictDir, plan, 1<<20)
	check(t, err)
	if !slices.Equal(snapshot.Dictionary, entries[:1]) || levelsDigest(t, dictDir) != digest {
		t.Fatal("a new selection and snapshot clock changed existing assignments")
	}
}

func levelsDigest(t *testing.T, dir string) [32]byte {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "*.lvl"))
	check(t, err)
	if len(paths) == 0 {
		t.Fatal("dictionary has no durable levels")
	}
	h := sha256.New()
	for _, path := range paths {
		b, err := os.ReadFile(path)
		check(t, err)
		_, _ = h.Write(b)
	}
	var sum [32]byte
	h.Sum(sum[:0])
	return sum
}

func TestDictionaryCannotModifyCheckpointOrDestination(t *testing.T) {
	checkpoint, plan, _ := makeCheckpoint(t)
	dest := filepath.Join(t.TempDir(), "output")
	for _, dict := range []string{checkpoint, filepath.Join(checkpoint, "names"), dest, filepath.Dir(dest)} {
		if _, err := v2convert.ConvertWithDictionary(t.Context(), checkpoint, dest, dict, plan, 1<<20); err == nil {
			t.Fatalf("accepted overlapping dictionary path %q", dict)
		}
	}
	if !reflect.DeepEqual(checkpointFiles(t, checkpoint), plan.Files) {
		t.Fatal("dictionary conversion modified the checkpoint")
	}
}
