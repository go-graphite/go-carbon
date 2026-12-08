package carbonserver

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

// A cache written as concurrent gzip members must read back through the
// ordinary reader exactly as a single-stream cache does.
func TestFLCv2MembersReadAsOneStream(t *testing.T) {
	t.Parallel()
	// Three members are enough to cross both a first and a later boundary.
	// Asking for eight workers also exercises the worker limit.
	const total = 2 * 65536
	count := total
	if testing.Short() {
		count = 4096
	}
	entries := make([]FLCEntry, count)
	for i := range entries {
		entries[i] = FLCEntry{Path: "/a/b" + strconv.Itoa(i%97) + "/m" + strconv.Itoa(i) + ".wsp", LogicalSize: int64(i), PhysicalSize: int64(2 * i), DataPoints: int64(3 * i), FirstSeenAt: int64(4 * i)}
	}
	entry := func(i int, e *FLCEntry) { *e = entries[i] }
	for _, c := range []struct{ n, workers int }{{0, 1}, {1, 1}, {4096, 1}, {total, 3}, {total, 8}} {
		t.Run(fmt.Sprintf("entries=%d/workers=%d", c.n, c.workers), func(t *testing.T) {
			if c.n > count {
				t.Skip("multi-member file list cache round trip")
			}
			if c.n == total {
				t.Parallel()
			}
			n, workers := c.n, c.workers
			path := filepath.Join(t.TempDir(), "flc")
			f, err := os.Create(path)
			if err != nil {
				t.Fatal(err)
			}
			w := bufio.NewWriter(f)
			if err = writeFLCv2Members(w, n, workers, entry); err != nil {
				t.Fatal(err)
			}
			if err = errors.Join(w.Flush(), f.Close()); err != nil {
				t.Fatal(err)
			}
			r, err := NewFileListCache(path, FLCVersionUnspecified, 'r')
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; ; i++ {
				got, err := r.Read()
				if errors.Is(err, io.EOF) {
					if i != n {
						t.Fatal("entries", workers, i)
					}
					break
				}
				if err != nil {
					t.Fatal(workers, i, err)
				}
				want := entries[i]
				if *got != want {
					t.Fatal("entry differs", workers, i, *got, want)
				}
			}
			_ = r.Close()
		})
	}
}
