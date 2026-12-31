package rulestore

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFilesystemConfinesOperations(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "bucket")
	if err := os.Mkdir(root, 0o750); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(parent, "outside")
	if err := os.WriteFile(outside, []byte("sentinel"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("..", filepath.Join(root, "escape")); err != nil {
		t.Fatal(err)
	}
	bucket, err := OpenFilesystem(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bucket.Close() })

	ctx := t.Context()
	for _, key := range []string{"../outside", "escape/outside"} {
		if _, err := bucket.Get(ctx, key); err == nil {
			t.Errorf("Get(%q) escaped the bucket", key)
		}
		if err := bucket.Put(ctx, key, []byte("unexpected")); err == nil {
			t.Errorf("Put(%q) escaped the bucket", key)
		}
		if err := bucket.Delete(ctx, key); err == nil {
			t.Errorf("Delete(%q) escaped the bucket", key)
		}
	}
	got, err := os.ReadFile(outside)
	if err != nil || string(got) != "sentinel" {
		t.Fatalf("outside file changed: %q, %v", got, err)
	}
}
