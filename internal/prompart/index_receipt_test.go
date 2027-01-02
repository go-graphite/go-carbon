//go:build linux || darwin

package prompart

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
)

func TestBlockImportVerifiesCopiedIndexes(t *testing.T) {
	src := importFixture(t)
	report, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: src, Root: t.TempDir(), Tenant: testTenant, BatchSeries: 1,
		PartBytes: DefaultPartBytes, PrepareIndexImages: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	manifest := readBatchFixture(t, report.Inventory)
	if len(manifest.Parts) != 3 {
		t.Fatalf("want three fixture parts, got %d", len(manifest.Parts))
	}
	standalone := t.TempDir()
	prepareTestImages(t, report.Inventory, standalone, len(manifest.Parts))
	copyDir := t.TempDir()
	copySealedFixture(t, report.Inventory, copyDir)
	for _, entry := range manifest.Parts {
		digest, err := entry.digest()
		if err != nil {
			t.Fatal(err)
		}
		name := indexImageName(digest)
		original := mustRead(t, filepath.Join(report.Inventory, entry.name(), name))
		inCopy := mustRead(t, filepath.Join(copyDir, entry.name(), name))
		regenerated := mustRead(t, filepath.Join(standalone, name))
		if !bytes.Equal(original, inCopy) || !bytes.Equal(original, regenerated) {
			t.Fatalf("import, standalone and copied images differ for %s", entry.name())
		}
	}
	cache := t.TempDir()
	options := ReaderOptions{UseImportedIndexes: true, IndexReceiptDir: cache}
	want := IndexVerificationReport{Parts: len(manifest.Parts)}
	first, err := VerifyImportedIndexes(t.Context(), copyDir, options)
	if err != nil || first != want {
		t.Fatalf("copied verification = %+v, %v; want %+v", first, err, want)
	}
	want.ReceiptHits = want.Parts
	second, err := VerifyImportedIndexes(t.Context(), copyDir, options)
	if err != nil || second != want {
		t.Fatalf("repeat verification = %+v, %v; want %+v", second, err, want)
	}

	// Receipt verification must reject a modified inode even when the file
	// size, mtime and image header digest all match the previously checked file.
	entry := manifest.Parts[0]
	digest, err := entry.digest()
	if err != nil {
		t.Fatal(err)
	}
	image := filepath.Join(copyDir, entry.name(), indexImageName(digest))
	flipSealedByte(t, image)
	if _, err := VerifyImportedIndexes(t.Context(), copyDir, options); !errors.Is(err, errIndexImage) {
		t.Fatalf("copied receipt hid image damage: %v", err)
	}
	req := prom.SelectRequest{Tenant: testTenant, Start: -10, End: 10}
	baseline := openTestReader(t, copyDir, ReaderOptions{})
	fallback := openTestReader(t, copyDir, options)
	if fallback.blocks[0].parts[0].mapped != nil ||
		!bytes.Equal(selectImageResponse(t, fallback, req), selectImageResponse(t, baseline, req)) {
		t.Fatal("damaged image did not fall back to the canonical response")
	}

	canonical := filepath.Join(copyDir, manifest.Parts[1].name(), indexName)
	flipSealedByte(t, canonical)
	if r, err := OpenReaderWithOptions(t.Context(), copyDir, options); err == nil {
		r.Close()
		t.Fatal("a receipt hid canonical index damage")
	}
}

func TestVerifyImportedIndexesReadOnly(t *testing.T) {
	inventory := runBatchFixture(t, importFixture(t), 1, DefaultPartBytes).Inventory
	images := t.TempDir()
	prepareTestImages(t, inventory, images, 3)
	for _, path := range []string{inventory, images} {
		if err := filepath.WalkDir(path, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			info, err := entry.Info()
			if err != nil {
				return err
			}
			mode := info.Mode().Perm()
			if mode&0222 != 0 {
				if err := os.Chmod(path, mode&^0222); err != nil {
					return err
				}
				t.Cleanup(func() {
					if err := os.Chmod(path, mode); err != nil {
						t.Error(err)
					}
				})
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	before, beforeImages := sealedObjectHashes(t, inventory), sealedObjectHashes(t, images)

	receipts := t.TempDir()
	options := ReaderOptions{UseImportedIndexes: true, MmapIndexDir: images, IndexReceiptDir: receipts}
	if report, err := VerifyImportedIndexes(t.Context(), inventory, options); err != nil || report != (IndexVerificationReport{Parts: 3}) {
		t.Fatalf("read-only verification = %+v, %v", report, err)
	}
	req := prom.SelectRequest{Tenant: testTenant, Start: -10, End: 10}
	baseline := openTestReader(t, inventory, ReaderOptions{})
	want := selectImageResponse(t, baseline, req)
	for range 2 {
		r := openTestReader(t, inventory, options)
		for _, part := range r.blocks[0].parts {
			if part.mapped == nil {
				t.Fatal("prepared index did not map on read-only restart")
			}
		}
		if got := selectImageResponse(t, r, req); !bytes.Equal(got, want) {
			t.Fatal("mapped and decoded response bytes differ")
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if report, err := VerifyImportedIndexes(t.Context(), inventory, options); err != nil || report != (IndexVerificationReport{Parts: 3, ReceiptHits: 3}) {
		t.Fatalf("read-only receipt reuse = %+v, %v", report, err)
	}
	options.IndexReceiptDir = inventory
	if _, err := VerifyImportedIndexes(t.Context(), inventory, options); err == nil {
		t.Fatal("verifier accepted the read-only inventory as receipt output")
	}
	if !reflect.DeepEqual(before, sealedObjectHashes(t, inventory)) ||
		!reflect.DeepEqual(beforeImages, sealedObjectHashes(t, images)) {
		t.Fatal("verification or restart changed sealed files")
	}
}

// spec: A resumed 3-part Prometheus import reuses its 1 verified part without rebuilding the index image.
func TestPerfImportBatchResumesVerifiedImages(t *testing.T) {
	src := importFixture(t)
	options := BatchImportOptions{
		Source: src, Root: t.TempDir(), Tenant: testTenant, BatchSeries: 1,
		PartBytes: DefaultPartBytes, PrepareIndexImages: true,
	}
	clean, err := ImportBatch(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	inventory := filepath.Join(ImportedRoot(root), filepath.Base(src))
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestImportBatchResume$")
	cmd.Env = append(os.Environ(), "PROMPART_TEST_CRASH_ROOT="+root,
		"PROMPART_TEST_CRASH_SOURCE="+src, "PROMPART_TEST_CRASH_MODE=mid", "PROMPART_TEST_CRASH_IMAGES=1")
	output, err := cmd.CombinedOutput()
	var crashed *exec.ExitError
	if !errors.As(err, &crashed) || crashed.ExitCode() != 86 {
		t.Fatalf("crash worker = %v, output %s", err, output)
	}
	first := readBatchFixture(t, clean.Inventory).Parts[0]
	digest, err := first.digest()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(inventory, first.name(), indexImageName(digest))
	image, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := os.Stat(path + indexReceiptSuffix)
	if err != nil {
		t.Fatal(err)
	}
	options.Root = root
	report, err := ImportBatch(t.Context(), options)
	if err != nil || report.ReusedParts != 1 || report.Parts != 3 || report.ManifestSHA256 != clean.ManifestSHA256 {
		t.Fatalf("resumed import = %+v, %v; clean %+v", report, err, clean)
	}
	for name, before := range map[string]fs.FileInfo{path: image, path + indexReceiptSuffix: receipt} {
		after, err := os.Stat(name)
		if err != nil || !os.SameFile(before, after) || !before.ModTime().Equal(after.ModTime()) {
			t.Fatalf("verified derivative was prepared again: %s (%v)", filepath.Base(name), err)
		}
	}
	want, got := sealedObjectHashes(t, clean.Inventory), sealedObjectHashes(t, inventory)
	// Receipts describe local inode identities. The data, canonical index,
	// manifest and mmap images must have identical bytes after resume.
	for _, hashes := range []map[string][sha256.Size]byte{want, got} {
		for path := range hashes {
			if strings.HasSuffix(path, indexReceiptSuffix) {
				delete(hashes, path)
			}
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatal("resumed and uninterrupted imports differ")
	}

	if report, err := VerifyImportedIndexes(t.Context(), inventory, ReaderOptions{
		UseImportedIndexes: true, IndexReceiptDir: t.TempDir(),
	}); err != nil || report != (IndexVerificationReport{Parts: 3, ReceiptHits: 3}) {
		t.Fatalf("resumed images and receipts = %+v, %v", report, err)
	}
}

func copySealedFixture(t *testing.T, src, dst string) {
	t.Helper()
	if err := fs.WalkDir(os.DirFS(src), ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || path == "." {
			return err
		}
		to := filepath.Join(dst, path)
		if entry.IsDir() {
			return os.Mkdir(to, 0700)
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		return os.WriteFile(to, mustRead(t, filepath.Join(src, path)), info.Mode().Perm())
	}); err != nil {
		t.Fatal(err)
	}
}

func flipSealedByte(t *testing.T, path string) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	data := mustRead(t, path)
	data[len(data)-1] ^= 1
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, info.Mode().Perm()); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
}
