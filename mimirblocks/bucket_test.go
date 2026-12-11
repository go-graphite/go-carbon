package mimirblocks

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestFileBucketRanges(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "block"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "block", "meta.json"), []byte("abcdef"), 0600); err != nil {
		t.Fatal(err)
	}
	bucket, err := OpenFileBucket(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer bucket.Close()
	for _, tc := range []struct {
		off, length int64
		want        string
	}{{0, -1, "abcdef"}, {1, 3, "bcd"}, {4, 99, "ef"}, {8, 1, ""}} {
		data, err := bucket.Get(t.Context(), "block/meta.json", tc.off, tc.length)
		if err != nil || string(data) != tc.want {
			t.Errorf("read %d:%d = %q, %v, want %q", tc.off, tc.length, data, err, tc.want)
		}
	}
	if n, err := bucket.Size(t.Context(), "block/meta.json"); err != nil || n != 6 {
		t.Fatalf("size = %d, %v", n, err)
	}
	if keys, err := bucket.List(t.Context(), "block/"); err != nil || !slices.Equal(keys, []string{"block/meta.json"}) {
		t.Fatalf("list = %v, %v", keys, err)
	}
	if _, err := bucket.Get(t.Context(), "missing", 0, -1); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing object error = %v", err)
	}
	if _, err := bucket.Get(t.Context(), "block/meta.json", -1, -1); err == nil {
		t.Fatal("read accepted a negative offset")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := bucket.Get(ctx, "block/meta.json", 0, -1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled read = %v", err)
	}
}

func TestFileBucketConfinesKeys(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("outside"), 0600); err != nil {
		t.Fatal(err)
	}
	bucket, err := OpenFileBucket(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer bucket.Close()
	for _, key := range []string{"../outside", "../../outside", "/outside", "block/../../outside"} {
		if _, err := bucket.Get(t.Context(), key, 0, -1); err == nil {
			t.Fatalf("accepted out-of-bucket key %q", key)
		}
	}
	if err := os.Symlink(outside, filepath.Join(dir, "link")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := bucket.Get(t.Context(), "link", 0, -1); err == nil {
		t.Fatal("read followed a symlink outside the bucket")
	}
	if m, err := bucket.mapObject(t.Context(), "link"); err == nil {
		_ = m.Unmap()
		t.Fatal("mmap followed a symlink outside the bucket")
	}
}
