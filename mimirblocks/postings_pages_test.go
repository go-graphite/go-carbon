package mimirblocks

import (
	"bytes"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

// spec: The Mimir postings sidecar stores the mixed-entropy fixture in fewer bytes than 1 raw copy of its postings table.
func TestPerfPostingsPagesPreserveRanges(t *testing.T) {
	raw := make([]byte, 3*postingsPageBytes+7)
	rng := rand.New(rand.NewSource(42))
	_, _ = rng.Read(raw[postingsPageBytes : 2*postingsPageBytes])
	copy(raw[len(raw)-7:], "endpage")
	dirSize := postingsDirectoryBytes(int64(len(raw)))
	name := filepath.Join(t.TempDir(), "postings")
	file, err := os.OpenFile(name, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err := file.WriteAt(raw, dirSize); err != nil {
		t.Fatal(err)
	}
	// The production builder packs a raw table mapped from the same file.
	mapped, err := fileutil.OpenMmapFile(name)
	if err != nil {
		t.Fatal(err)
	}
	size, err := packPostings(t.Context(), file, 0, dirSize, mapped.Bytes()[dirSize:])
	if closeErr := mapped.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err != nil {
		t.Fatal(err)
	}
	if size >= int64(len(raw)) {
		t.Fatalf("sidecar did not shrink: %d bytes", size)
	}
	packed := make([]byte, size)
	if _, err := file.ReadAt(packed, 0); err != nil {
		t.Fatal(err)
	}
	pages := postingsPages{int64(len(raw)), packed[:dirSize], packed[dirSize:]}
	if !pages.valid() {
		t.Fatal("invalid postings directory")
	}
	for _, span := range [][2]int{{0, 1}, {postingsPageBytes - 2, 8}, {1, len(raw) - 1}, {len(raw) - 4, 4}} {
		pos, n := span[0], span[1]
		got, err := pages.read(t.Context(), int64(pos), n)
		if err != nil || len(got) < n || !bytes.Equal(got[:n], raw[pos:pos+n]) {
			t.Fatalf("range at %d length %d does not match: %v", pos, n, err)
		}
	}
	pages.index[0] = 1
	if pages.valid() {
		t.Fatal("accepted a directory that skips the first byte")
	}
}
