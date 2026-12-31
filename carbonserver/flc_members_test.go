package carbonserver

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
)

// A cache written as concurrent gzip members must read back through the
// ordinary reader exactly as a single-stream cache does.
func TestFLCv2MembersReadAsOneStream(t *testing.T) {
	t.Parallel()
	// The writer allows another member per 64 K entries. The larger cases
	// have uneven chunk sizes, and the request for eight workers is capped at four.
	const memberRows = 1 << 16
	path := func(i int) string {
		return "/a/b" + strconv.Itoa(i%97) + "/m" + strconv.Itoa(i) + ".wsp"
	}
	largePaths := sync.OnceValue(func() []string {
		paths := make([]string, 3*memberRows+1)
		for i := range paths {
			paths[i] = path(i)
		}
		return paths
	})
	for _, c := range []struct{ n, workers int }{{0, 1}, {1, 1}, {4096, 1}, {2*memberRows + 1, 3}, {3*memberRows + 1, 8}} {
		t.Run(fmt.Sprintf("entries=%d/workers=%d", c.n, c.workers), func(t *testing.T) {
			if testing.Short() && c.workers > 1 {
				t.Skip("multi-member file list cache round trip")
			}
			if c.workers > 1 {
				t.Parallel()
			}
			n, workers := c.n, c.workers
			var paths []string
			if workers > 1 {
				paths = largePaths()[:n]
			} else {
				paths = make([]string, n)
				for i := range paths {
					paths[i] = path(i)
				}
			}
			entry := func(i int, e *FLCEntry) {
				// Paths identify every row. Use distinct, repeating stats
				// so compression spends less work on a second row index.
				stat := int64(i % 97)
				*e = FLCEntry{
					Path: paths[i], LogicalSize: stat, PhysicalSize: 1<<8 | stat,
					DataPoints: 1<<16 | stat, FirstSeenAt: 1<<32 | stat,
				}
			}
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
			defer r.Close()
			var want FLCEntry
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
				entry(i, &want)
				if *got != want {
					t.Fatal("entry differs", workers, i, *got, want)
				}
			}
		})
	}
}
