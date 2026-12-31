package v2core

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2convert"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2dict"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

func ownerRows(t *testing.T, s *Snapshot) map[string][]byte {
	t.Helper()
	parts, err := s.Parts()
	check(t, err)
	rows := make(map[string][]byte)
	for _, p := range parts {
		check(t, s.Scan(t.Context(), p.Scope, func(r v2part.Row) error {
			if _, duplicate := rows[string(r.Key)]; duplicate {
				return fmt.Errorf("duplicate logical row %x", r.Key)
			}
			rows[string(r.Key)] = bytes.Clone(r.Value)
			return nil
		}))
	}
	return rows
}

func openSnapshot(t *testing.T, root string) *Snapshot {
	t.Helper()
	e, err := OpenReadOnly(t.Context(), root)
	check(t, err)
	t.Cleanup(func() { check(t, e.Close()) })
	s, err := e.Snapshot()
	check(t, err)
	t.Cleanup(func() { check(t, s.Close()) })
	return s
}

func assertPackedBindings(t *testing.T, s *Snapshot, r v2convert.Receipt) {
	t.Helper()
	for _, entry := range r.Dictionary {
		want, err := entry.ExactName()
		check(t, err)
		name, ok, err := s.LookupName(r.Group, entry.VShard, entry.ID)
		check(t, err)
		if !ok || name != want {
			t.Fatalf("lookup = %q, want %q", name, want)
		}
		id, ok, err := s.PackedID(r.Group, name)
		check(t, err)
		if !ok || !IsPackedID(id) || id != packID(entry.VShard, entry.ID) {
			t.Fatalf("packed ID = %d, %t for %q", id, ok, name)
		}
		p, ok, err := s.LookupApplicationPolicy(id)
		check(t, err)
		if !ok || p.Group != r.Group || p.Name != name || string(p.definition) != entry.Policy {
			t.Fatalf("packed policy differs for %q", name)
		}
		c := p.Config()
		c.Archives[0].Count++
		if p.Config().Archives[0] == c.Archives[0] {
			t.Fatal("returned config can mutate the catalog")
		}
	}
}

func TestPackedOwnerDifferential(t *testing.T) {
	ctx := t.Context()
	base := t.TempDir()
	// These two literal names have the same route. A different shard below
	// can reuse local ID zero without sharing their packed identities.
	a, b := "test.archive", "test.earlier.974"
	shard := partsformat.Route(partsformat.ID(a))
	unusual := "fixture.tag;key=\"\\\x00\n雪"
	if partsformat.Route(partsformat.ID(b)) != shard || partsformat.Route(partsformat.ID(unusual)) == shard {
		t.Fatal("fixture routing changed")
	}
	source, plan := makeCheckpoint(t, base, []string{a, b, unusual})
	dictionary := filepath.Join(base, "dict")
	d, err := v2dict.Open(dictionary, v2dict.Options{})
	check(t, err)
	// Admit the colliding names in reverse order so local ID order differs
	// from name-key order. Conversion and retries must keep those IDs.
	for i, name := range []string{b, a} {
		id, err := d.Assign(string(plan.Group), shard, name)
		check(t, err)
		if id != uint32(i) {
			t.Fatalf("dictionary ID %d for %q", id, name)
		}
	}
	check(t, d.Sync())
	check(t, d.Close())

	legacy := filepath.Join(base, "legacy")
	legacyExport := filepath.Join(base, "name-export")
	_, err = v2convert.ConvertWithLayout(ctx, source, legacyExport, dictionary, v2convert.DenseLayout, plan, 1<<20)
	check(t, err)
	check(t, Bootstrap(ctx, legacy, legacyExport, dictionary))
	old := openSnapshot(t, legacy)
	legacyRows := ownerRows(t, old)
	if id, ok, err := old.PackedID(plan.Group, a); err != nil || ok || id != 0 {
		t.Fatalf("G33 owner reported a packed ID: %d %t %v", id, ok, err)
	}

	var firstSHA string
	var firstIDs []v2convert.DictionaryEntry
	for _, layout := range []string{v2convert.SingletonLayout, v2convert.DenseLayout} {
		t.Run(layout, func(t *testing.T) {
			root := filepath.Join(base, layout+"-owner")
			export := filepath.Join(base, layout+"-export")
			r, err := v2convert.ConvertWithKeyPolicy(ctx, source, export, dictionary, layout, v2convert.PackedKeys, plan, 1<<20)
			check(t, err)
			if firstSHA == "" {
				firstSHA, firstIDs = r.DictionarySHA256, r.Dictionary
			} else if firstSHA != r.DictionarySHA256 || !slices.Equal(firstIDs, r.Dictionary) {
				t.Fatal("repeat conversion changed the packed bindings or the dictionary digest")
			}
			check(t, BootstrapWithKeyPolicy(ctx, root, export, dictionary, v2convert.PackedKeys))
			s := openSnapshot(t, root)
			assertPackedBindings(t, s, r)
			if actual := ownerRows(t, s); !reflect.DeepEqual(actual, legacyRows) || uint64(len(actual)) != r.Records {
				t.Fatal("logical rows differ from the G33 reference")
			}
			saved := filepath.Join(base, layout+"-saved")
			check(t, s.Save(ctx, saved))
			reopened := openSnapshot(t, saved)
			assertPackedBindings(t, reopened, r)
			if !reflect.DeepEqual(ownerRows(t, reopened), legacyRows) {
				t.Fatal("saved owner differs from the G33 reference")
			}
		})
	}
}

func TestPackedOwnerPreservesNonUTF8Name(t *testing.T) {
	base := t.TempDir()
	names := []string{"fixture.\xff\x00\x80", "fixture.\ufffd\x00\ufffd"}
	source, plan := makeCheckpoint(t, base, names)
	plan.Names, plan.NameBytes = nil, [][]byte{[]byte(names[0]), []byte(names[1])}
	export, dictionary := filepath.Join(base, "export"), filepath.Join(base, "dictionary")
	r, err := v2convert.ConvertWithKeyPolicy(t.Context(), source, export, dictionary, v2convert.DenseLayout, v2convert.PackedKeys, plan, 1<<20)
	check(t, err)
	selected, err := r.SelectedNames()
	check(t, err)
	if len(r.NameBytes) != 2 || !slices.Contains(selected, names[0]) || !slices.Contains(selected, names[1]) {
		t.Fatalf("selected names differ: %q", selected)
	}
	root := filepath.Join(base, "owner")
	check(t, BootstrapWithKeyPolicy(t.Context(), root, export, dictionary, v2convert.PackedKeys))
	s := openSnapshot(t, root)
	assertPackedBindings(t, s, r)
	got := make(map[string]int)
	for raw := range ownerRows(t, s) {
		key, err := partsformat.Decode([]byte(raw))
		check(t, err)
		got[string(key.Metric)]++
	}
	for _, name := range names {
		if got[name] != 3 {
			t.Fatalf("got %d rows for %q", got[name], name)
		}
	}
	if len(got) != len(names) {
		t.Fatalf("unexpected names: %v", got)
	}
}

func TestPackedOwnerRefusesUnboundPolicy(t *testing.T) {
	f := convertExport(t, v2convert.DenseLayout, v2convert.PackedKeys, []string{"fixture.archive"})
	root := f.destination()
	ctx := t.Context()
	if err := Bootstrap(ctx, root, f.export, f.dictionary); err == nil || !strings.Contains(err.Error(), "key policy") {
		t.Fatalf("implicit packed bootstrap: %v", err)
	}
	if err := BootstrapWithKeyPolicy(ctx, root, f.export, "", v2convert.PackedKeys); err == nil {
		t.Fatal("packed bootstrap accepted a missing dictionary")
	}
	// A re-digested receipt still cannot admit an invalid schema.
	bad := f.receipt
	bad.Dictionary = slices.Clone(bad.Dictionary)
	bad.Dictionary[0].Policy = `{"Archives":[],"Method":1,"XFilesFactor":0.5}`
	bindings, err := bad.PackedBindings()
	check(t, err)
	bad.DictionarySHA256, err = v2dict.BindingDigest(string(bad.Group), bindings)
	check(t, err)
	path := filepath.Join(f.export, "receipt.json")
	original, err := os.ReadFile(path)
	check(t, err)
	encoded, err := json.Marshal(bad)
	check(t, err)
	check(t, os.WriteFile(path, encoded, 0600))
	err = BootstrapWithKeyPolicy(ctx, root, f.export, f.dictionary, v2convert.PackedKeys)
	if err == nil || !strings.Contains(err.Error(), "application policy") {
		t.Fatalf("accepted invalid application policy: %v", err)
	}
	check(t, os.WriteFile(path, original, 0600))
	check(t, BootstrapWithKeyPolicy(ctx, root, f.export, f.dictionary, v2convert.PackedKeys))

	// A committed batch that removes a packed name is rejected on reopen,
	// even though the immutable SST and original part binding still exist.
	binding := f.receipt.Dictionary[0]
	key := binary.BigEndian.AppendUint64(bytes.Clone(packedPrefix), packID(binding.VShard, binding.ID))
	db, err := pebble.Open(filepath.Join(root, firstOwner), &pebble.Options{})
	check(t, err)
	check(t, db.Delete(key, pebble.Sync))
	check(t, db.Close())
	owner, err := OpenReadOnly(ctx, root)
	if owner != nil {
		check(t, owner.Close())
	}
	if err == nil || !strings.Contains(err.Error(), "missing packed catalog bindings") {
		t.Fatalf("opened catalog with a missing packed binding: %v", err)
	}
}
