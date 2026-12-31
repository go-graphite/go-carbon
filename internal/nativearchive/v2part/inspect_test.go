package v2part

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
)

func openTestRoot(t *testing.T, dir string) *os.Root {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return root
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestNativeDescriptorAndSSTGolden(t *testing.T) {
	root := openTestRoot(t, "testdata")
	for _, tt := range []struct {
		file, descriptor string
		version          uint32
		scope            Scope
		records          uint64
	}{
		{"gcp3.sst", "descriptor.json", SchemaVersion, Scope{Group: "example/cell-3", VShard: 2220, Partition: -7, Part: PartID{1, 2, 3, 4}}, 3},
		{"dense.sst", "dense-descriptor.json", GroupFileVersion, Scope{Group: "example/cell-3", VShard: GroupVShard, Part: PartID{1, 2, 3, 4}}, 6},
	} {
		t.Run(tt.file, func(t *testing.T) {
			raw := readFixture(t, tt.descriptor)
			d, err := ParseDescriptor(raw)
			if err != nil {
				t.Fatal(err)
			}
			if d.Version != tt.version || d.Source.Incarnation != (PartID{9}) || d.Source.Stream != "input-0" {
				t.Fatalf("changed version or provenance: %+v", d)
			}
			canonical, err := d.MarshalBinary()
			if err != nil || !bytes.Equal(raw, canonical) {
				t.Fatalf("descriptor bytes changed: %v", err)
			}
			digest, err := d.Digest()
			if err != nil || digest != sha256.Sum256(append([]byte("go-carbon-v2part-descriptor-v1\x00"), raw...)) {
				t.Fatalf("descriptor digest changed: %x %v", digest, err)
			}
			fileBytes := readFixture(t, tt.file)
			h, err := Inspect(t.Context(), root, tt.file, &d)
			want := Header{Scope: tt.scope, Format: "(RocksDB,v2)", Bytes: uint64(len(fileBytes)), SHA256: sha256.Sum256(fileBytes), Records: tt.records}
			if err != nil || h != want {
				t.Fatalf("header = %+v, want %+v (%v)", h, want, err)
			}
			d.Coverage.Records++
			if _, err := Inspect(t.Context(), root, tt.file, &d); err == nil {
				t.Fatal("accepted descriptor with wrong SST record count")
			}
		})
	}
}

func TestLegacyPartOpen(t *testing.T) {
	dir := t.TempDir()
	f, err := vfs.Default.Create(filepath.Join(dir, "legacy.sst"))
	if err != nil {
		t.Fatal(err)
	}
	w := sstable.NewWriter(objstorageprovider.NewFileWritable(f), sstable.WriterOptions{TableFormat: sstable.TableFormatLevelDB})
	key := Key{Group: "example", VShard: partsformat.Route("sample.metric"), Metric: "sample.metric", Partition: -10, Part: PartID{1}}
	for _, slot := range []int64{-2, 4} {
		key.BlockStart = slot
		raw, err := partsformat.Encode(key)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Add(sstable.InternalKey{UserKey: raw, Trailer: uint64(pebble.InternalKeyKindSet)}, []byte{0x42}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	root := openTestRoot(t, dir)
	h, err := Inspect(t.Context(), root, "legacy.sst", nil)
	if err != nil || h.Scope != (Scope{Group: key.Group, VShard: key.VShard, Partition: key.Partition, Part: key.Part}) || h.Records != 2 || h.Format != "(LevelDB)" {
		t.Fatalf("legacy header = %+v: %v", h, err)
	}
}

func TestDescriptorAndPartTamper(t *testing.T) {
	raw := readFixture(t, "descriptor.json")
	for _, data := range [][]byte{
		append(bytes.Clone(raw), '\n'),
		append([]byte(`{"Version":1,`), raw[1:]...),
		bytes.Replace(raw, []byte(`"Version":1`), []byte(`"Version":3`), 1),
		bytes.Replace(raw, []byte(`"MinOrder":7`), []byte(`"MinOrder":10`), 1),
	} {
		if _, err := ParseDescriptor(data); err == nil {
			t.Fatalf("accepted invalid descriptor %s", data)
		}
	}
	d, err := ParseDescriptor(raw)
	if err != nil {
		t.Fatal(err)
	}
	part := readFixture(t, "gcp3.sst")
	part[len(part)/2] ^= 1
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "tampered.sst"), part, 0600); err != nil {
		t.Fatal(err)
	}
	h, err := Inspect(t.Context(), openTestRoot(t, dir), "tampered.sst", &d)
	if !errors.Is(err, ErrDigestMismatch) || h.SHA256 != sha256.Sum256(part) || h.Bytes != d.Bytes {
		t.Fatalf("tamper result = %+v: %v", h, err)
	}
}
