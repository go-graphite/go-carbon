package main

import (
	"bytes"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"testing"
)

func TestRunRequiresExplicitOwner(t *testing.T) {
	dir := t.TempDir()
	for _, args := range [][]string{nil, {"-root", dir, "extra"}} {
		var out, stderr bytes.Buffer
		if err := runNative(t.Context(), args, &out, &stderr); err == nil || out.Len() != 0 {
			t.Fatalf("runNative(%v): output=%q err=%v", args, &out, err)
		}
	}
	var out, stderr bytes.Buffer
	if err := runNative(t.Context(), []string{"-help"}, &out, &stderr); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("help: %v", err)
	}
	for _, root := range []string{dir, filepath.Join(dir, "absent")} {
		if err := runNative(t.Context(), []string{"-root", root}, &out, &stderr); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("startup with no committed owner: %v", err)
		}
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 || out.Len() != 0 {
		t.Fatalf("failed startup left files or signaled readiness: %v %v %q", files, err, &out)
	}
}

func TestApplicationFileRequiresRegularInput(t *testing.T) {
	if err := applyFile(t.Context(), nil, t.TempDir()); err == nil ||
		err.Error() != "native application input must be a regular file" {
		t.Fatalf("apply directory: %v", err)
	}
}
