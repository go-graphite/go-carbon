//go:build linux || darwin

package prompart

import (
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"

	"golang.org/x/sys/unix"
)

func TestImportBatchWithLowDescriptorLimit(t *testing.T) {
	if source := os.Getenv("PROMPART_TEST_LIMITED_SOURCE"); source != "" {
		// Lower the limit in the child so other test cases keep their budget.
		var limit unix.Rlimit
		if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &limit); err != nil {
			t.Fatal(err)
		}
		limit.Cur = min(limit.Cur, 64)
		if err := unix.Setrlimit(unix.RLIMIT_NOFILE, &limit); err != nil {
			t.Fatal(err)
		}
		if batchChunkReadersFit(filepath.Join(source, "chunks")) {
			t.Fatal("enabled per-batch chunk readers under the descriptor limit")
		}
		if _, err := ImportBatch(t.Context(), BatchImportOptions{
			Source: source, Root: os.Getenv("PROMPART_TEST_LIMITED_ROOT"), Tenant: testTenant,
			BatchSeries: 1, PartBytes: DefaultPartBytes,
		}); err != nil {
			t.Fatal(err)
		}
		return
	}
	source := importFixture(t)
	clean := runBatchFixture(t, source, 1, DefaultPartBytes)
	root := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestImportBatchWithLowDescriptorLimit$")
	cmd.Env = append(os.Environ(), "PROMPART_TEST_LIMITED_SOURCE="+source, "PROMPART_TEST_LIMITED_ROOT="+root)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("import with limited file descriptors: %v\n%s", err, out)
	}
	got := filepath.Join(ImportedRoot(root), filepath.Base(source))
	if !reflect.DeepEqual(sealedObjectHashes(t, got), sealedObjectHashes(t, clean.Inventory)) {
		t.Fatal("shared chunk reader changed the import bytes")
	}
}
