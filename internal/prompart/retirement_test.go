package prompart

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2root"
)

func TestRetirementKeepsSparseFallbackAvailable(t *testing.T) {
	root := t.TempDir()
	report, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: importFixture(t), Tenant: testTenant, Root: root, BatchSeries: 8, PartBytes: DefaultPartBytes,
		PrepareIndexImages: true, BuildSparseIndex: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	options := ReaderOptions{UseImportedIndexes: true, SparseIndexMinAge: time.Hour}
	pinned := openTestReader(t, root, options)
	part := pinned.blocks[0].parts[0]
	if part.sparse == nil || part.sparse.full != nil {
		t.Fatal("wanted a sparse reader that has not opened its full index")
	}
	imported := filepath.Join(root, intakeGroup, "imported")
	block := filepath.Join(imported, report.Block)
	entries, err := os.ReadDir(imported)
	if err != nil || len(entries) != 1 || entries[0].Name() != filepath.Base(block) {
		t.Fatalf("unexpected imported inventory: %v %v", entries, err)
	}
	request := prom.SelectRequest{Tenant: testTenant, Start: -10, End: 19,
		Matchers: []prom.Matcher{{Name: prom.NameLabel, Type: "=~", Value: "alpha|beta"}}}
	control := openTestReader(t, root, ReaderOptions{UseImportedIndexes: true})
	want := selectImageResponse(t, control, request)
	journal := filepath.Join(root, v2root.RetirementDirectory)
	if err := os.Mkdir(journal, 0700); err != nil {
		t.Fatal(err)
	}
	detached := filepath.Join(journal, "data")
	if err := os.Rename(block, detached); err != nil {
		t.Fatal(err)
	}
	archive, err := os.OpenRoot(detached)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	lease, err := v2root.ArchiveLease(archive, true)
	if err == nil {
		_ = lease.Close()
		t.Fatal("retirement acquired an exclusive lease with readers pinned")
	}
	if !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatal(err)
	}
	if got := selectImageResponse(t, pinned, request); !bytes.Equal(got, want) {
		t.Fatal("pinned sparse reader changed its response across detach")
	}
	if part.sparse.full == nil {
		t.Fatal("expected query to reopen the full index after detach")
	}
	reopened := openTestReader(t, root, options)
	if len(reopened.blocks) != 0 {
		t.Fatal("reopened reader saw the detached block")
	}
}
