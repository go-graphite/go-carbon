package alertstore

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestConfigWirePreservesRawYAMLAndExtensions(t *testing.T) {
	const raw = "# authored config\nroute: {receiver: sink}\nreceivers: [{name: sink}]\n"
	const originalBody = "{{ define \"message\" }}hello{{ end }}\n"
	extension := appendString(nil, 31, "extension")
	template := appendString(bytes.Clone(extension), 2, originalBody)
	template = appendString(template, 1, "message.tmpl")
	data := appendString(bytes.Clone(extension), 2, raw)
	data = appendString(data, 1, "tenant")
	data = appendBytes(data, 3, template)

	cfg, err := DecodeConfig(data)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Tenant != "tenant" || cfg.RawConfig != raw || cfg.Templates[0].Body != originalBody {
		t.Fatalf("config lost authored data: %+v", cfg)
	}
	if !bytes.Equal(cfg.Encode(), data) {
		t.Fatal("untouched config changed byte layout")
	}
	cfg.ReplaceTemplates(map[string]string{"message.tmpl": "changed", "Extra.tmpl": "extra"})
	decoded, err := DecodeConfig(cfg.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded.unknown, extension) || !bytes.Equal(decoded.Templates[0].unknown, extension) {
		t.Fatal("config update lost extension fields")
	}
	if decoded.RawConfig != raw || len(decoded.Templates) != 2 || decoded.Templates[0].Body != "changed" || decoded.Templates[1].Name != "Extra.tmpl" {
		t.Fatalf("config update changed template order or content: %+v", decoded)
	}
}

func TestFilesystemConfigKeys(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	b, err := OpenFilesystem(dir, true)
	if err != nil && err.Error() == "Alertmanager config requires a case-sensitive filesystem bucket" {
		t.Skip("case-distinct writes require a case-sensitive temporary volume")
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	store := Store{Bucket: b}
	for _, id := range []string{"Tenant-A", "tenant-a"} {
		if err := store.PutConfig(ctx, Config{Tenant: id, RawConfig: id}); err != nil {
			t.Fatal(err)
		}
		if info, err := os.Stat(filepath.Join(dir, "alerts", id)); err != nil || info.Size() == 0 {
			t.Fatalf("missing original key for %q: %v", id, err)
		}
	}
	for _, id := range []string{"Tenant-A", "tenant-a"} {
		obj, err := store.GetConfig(ctx, id)
		if err != nil || obj.RawConfig != id {
			t.Fatalf("load %q: %+v, %v", id, obj, err)
		}
	}
	if err := store.DeleteConfig(ctx, "Tenant-A"); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteConfig(ctx, "Tenant-A"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetConfig(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{".", "..", "../foreign", "foreign/id", "foreign\\id", strings.Repeat("x", 151), ""} {
		if err := store.PutConfig(ctx, Config{Tenant: id}); err == nil {
			t.Errorf("accepted invalid tenant %q", id)
		}
		if _, err := store.GetFullState(ctx, id); err == nil || errors.Is(err, ErrNotFound) {
			t.Errorf("accepted invalid checkpoint tenant %q: %v", id, err)
		}
	}
	if err := os.Symlink("tenant-a", filepath.Join(dir, "alerts", "alias")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetConfig(ctx, "alias"); err == nil {
		t.Fatal("loaded another tenant through a symlink")
	}
}

func TestReadOnlyFilesystemKeepsExactCase(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	checkpoint := filepath.Join(dir, "alertmanager", "Tenant", "fullstate")
	if err := os.MkdirAll(filepath.Dir(checkpoint), 0750); err != nil {
		t.Fatal(err)
	}
	// The wrapper can contain an empty upstream state.
	original := []byte{0x0a, 0x00}
	if err := os.WriteFile(checkpoint, original, 0400); err != nil {
		t.Fatal(err)
	}
	b, err := OpenFilesystem(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	store := Store{Bucket: b}
	if _, err := store.GetFullState(ctx, "Tenant"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetFullState(ctx, "tenant"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("wrong case: %v", err)
	}
	if err := store.PutConfig(ctx, Config{Tenant: "Tenant"}); err == nil {
		t.Fatal("read-only bucket wrote config")
	}
	if err := b.Delete(ctx, "alertmanager/Tenant/fullstate"); err == nil {
		t.Fatal("read-only bucket deleted checkpoint")
	}
	after, err := os.ReadFile(checkpoint)
	if err != nil || !bytes.Equal(after, original) {
		t.Fatalf("checkpoint changed: %x, %v", after, err)
	}
}

func TestCheckpointRejectsInvalidEnvelopeAndPart(t *testing.T) {
	for _, raw := range [][]byte{{0x0a, 0x08, 'x'}, {0x0a, 0x02, 0x0a, 0x05}} {
		if _, err := DecodeFullState(raw); err == nil {
			t.Errorf("accepted invalid checkpoint %x", raw)
		}
	}
}
