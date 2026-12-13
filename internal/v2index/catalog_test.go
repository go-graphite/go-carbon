package v2index

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"iter"
	"os"
	"slices"
	"testing"
)

func TestProjectionRestart(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	names := []string{"fixture.zone", "fixture.zone.cpu", "fixture.zone.ram", "fixture..zone.ram", "fixture.tag;group=sample"}
	open := func(digest string, count int, source iter.Seq[string]) *Snapshot {
		t.Helper()
		s, err := Open(t.Context(), root, digest, count, 4000, source)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	assertPaths := func(s *Snapshot, prefix string, depth int, want ...string) {
		t.Helper()
		var got []string
		err := s.VisitPaths(t.Context(), prefix, depth, func(path string, leaf bool) {
			got = append(got, fmt.Sprintf("%s:%t", path, leaf))
		})
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("paths %q = %v, %v, want %v", prefix, got, err, want)
		}
	}

	first := open("first", len(names), slices.Values(names))
	assertPaths(first, "fixture/", 2, "fixture/tag;group=sample:true", "fixture/zone:true", "fixture/zone:false")
	assertPaths(first, "fixture/zone/", 3, "fixture/zone/cpu:true", "fixture/zone/ram:true")
	unused := func(func(string) bool) { t.Fatal("valid restart must reuse the base without enumerating names") }
	assertPaths(open("first", len(names), unused), "fixture/zone/", 3, "fixture/zone/cpu:true", "fixture/zone/ram:true")

	// Keep the packed count the same to exercise the dictionary identity.
	next := []string{"fixture.other", "fixture.zone.io", "fixture.zone2.io", "fixture.zone2.ram", "fixture.extra"}
	assertPaths(open("next", len(next), slices.Values(next)), "fixture/zone/", 3, "fixture/zone/io:true")
	assertPaths(open("next", len(next), unused), "fixture/zone/", 3, "fixture/zone/io:true")
	assertPaths(first, "fixture/zone/", 3, "fixture/zone/cpu:true", "fixture/zone/ram:true")

	cache, err := root.ReadFile(baseName)
	if err != nil {
		t.Fatal(err)
	}
	cache[len(cache)-1] ^= 0x80 // Keep a well-formed file with a bad checksum.
	if err := root.WriteFile(baseName, cache, 0600); err != nil {
		t.Fatal(err)
	}
	assertPaths(open("next", len(next), slices.Values(next)), "fixture/zone/", 3, "fixture/zone/io:true")
	assertPaths(open("next", len(next), unused), "fixture/zone/", 3, "fixture/zone/io:true")

	// A projection which cannot be written still answers from its catalog.
	if err := root.Remove(baseName); err != nil {
		t.Fatal(err)
	}
	if err := root.Mkdir(baseName, 0700); err != nil {
		t.Fatal(err)
	}
	assertPaths(open("next", len(next), slices.Values(next)), "fixture/zone/", 3, "fixture/zone/io:true")
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil || len(entries) != 1 || entries[0].Name() != baseName {
		t.Fatalf("interrupted publication left scratch entries: %v, %v", entries, err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err = first.VisitPaths(ctx, "", 1, func(string, bool) { t.Error("canceled scan visited a path") })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled scan returned %v", err)
	}
	if _, err := Open(ctx, root, "next", len(next), 4000, unused); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled open returned %v", err)
	}
}
