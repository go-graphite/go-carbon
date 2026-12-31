package prompart

import (
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

func TestInspectImportedBlock(t *testing.T) {
	batch := runBatchFixture(t, importFixture(t), 2, DefaultPartBytes)
	root, err := os.OpenRoot(batch.Inventory)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	m, err := readInventory(root)
	if err != nil {
		t.Fatal(err)
	}
	parts, err := InspectImportedBlock(t.Context(), root)
	if err != nil || len(parts) != 2 {
		t.Fatalf("inspect: %+v %v", parts, err)
	}
	for i, p := range parts {
		if p.Err != nil || p.Name != m.Parts[i].name() || p.Group != intakeGroup || p.Encoding != compactSourceVersion || p.Source.Stream != importStream || p.ID == (v2part.PartID{}) || len(p.Files) != 3 {
			t.Fatalf("invalid part: %+v", p)
		}
		for _, f := range p.Files {
			raw := mustRead(t, filepath.Join(batch.Inventory, p.Name, f.Name))
			if f.Bytes != uint64(len(raw)) || f.SHA256 != sha256.Sum256(raw) {
				t.Fatalf("observed fingerprint differs from bytes: %+v", f)
			}
		}
	}

	path := filepath.Join(batch.Inventory, parts[0].Name, dataName)
	raw := mustRead(t, path)
	raw[len(raw)-1] ^= 1
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(batch.Inventory, parts[1].Name, indexName)); err != nil {
		t.Fatal(err)
	}
	parts, err = InspectImportedBlock(t.Context(), root)
	if err != nil || len(parts) != 2 || !errors.Is(parts[0].Err, v2part.ErrDigestMismatch) || !errors.Is(parts[1].Err, os.ErrNotExist) {
		t.Fatalf("missing or corrupt blob reported incorrectly: %+v %v", parts, err)
	}
}
