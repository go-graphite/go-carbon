package prompart

import (
	"bytes"
	"encoding/hex"
	"errors"
	"path/filepath"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/points"
)

func TestCompactRecoveryArchiveReceipts(t *testing.T) {
	f := newCatalogFixture(t)
	owner := v2part.PartID{1}
	dir := f.seal(t, owner, 1, 1, testTenant, points.Point{Timestamp: 10, Value: 1})
	seal, err := OpenFloatSeal(t.Context(), dir, owner, 1, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	defer seal.Close()
	archive := filepath.Join(t.TempDir(), "archive")
	view, _, err := PublishFloatArchive(t.Context(), archive, owner, 1, 1, []FloatSeal{seal}, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := view.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.writer.publishCatalogGeneration(t.Context(), testCatalog, archive, owner, 1, 1, v2part.Digest{}, false, false, nil); err != nil {
		t.Fatal(err)
	}
	root, _, _ := f.current(t)
	g := root.Owners[0].Generations[0]
	source := f.writer.catalogReadback()
	name := hex.EncodeToString(owner[:])
	verified := make(map[string]verifiedCompactArchive)
	if err := source.verifyCompactRecoveryArchives(t.Context(), testCatalog, name, []catalogGeneration{g}, nil, verified); err != nil {
		t.Fatal(err)
	}
	objects := verified[g.Manifest].objects
	if len(objects) != 4 {
		t.Fatalf("want manifest, descriptor, data and index receipts, got %v", objects)
	}
	key := s3ObjectKey(catalogShard(testCatalog, name, g), "data", objects[2].pin)
	if objects[2].key != key {
		t.Fatalf("expected the data receipt, got %s", objects[2].key)
	}
	// This endpoint omits SHA-256 on HEAD. It must fall back to reading the body.
	check := func(g catalogGeneration) error {
		return source.verifyCompactRecoveryArchives(t.Context(), testCatalog, name, []catalogGeneration{g}, verified, make(map[string]verifiedCompactArchive))
	}
	if err := check(g); err != nil {
		t.Fatal(err)
	}
	f.store.mu.Lock()
	good := f.store.objects[key]
	bad := bytes.Clone(good)
	bad[len(bad)-1] ^= 1
	f.store.objects[key] = bad
	f.store.mu.Unlock()
	if err := check(g); !errors.Is(err, ErrS3Corrupt) {
		t.Fatalf("same-length replacement with no checksum: %v", err)
	}
	f.store.mu.Lock()
	f.store.objects[key] = good
	f.store.mu.Unlock()
	g.Tenants = append([]catalogTenant(nil), g.Tenants...)
	g.Tenants[0].MaxMS++
	if err := check(g); !errors.Is(err, ErrS3Corrupt) {
		t.Fatalf("receipt reused despite changed catalog bounds: %v", err)
	}
}
