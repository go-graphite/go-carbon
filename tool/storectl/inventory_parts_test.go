package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2convert"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

func copyPartFixture(t *testing.T, dir, file, source string) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "internal", "v2part", "testdata", source))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, file), raw, 0400); err != nil {
		t.Fatal(err)
	}
}

func TestPartsInventoryJSONGolden(t *testing.T) {
	dir := t.TempDir()
	copyPartFixture(t, dir, "example.sst", "gcp3.sst")
	copyPartFixture(t, dir, "example.sst.descriptor", "descriptor.json")
	var stdout bytes.Buffer
	if err := inventoryParts(t.Context(), []string{"-dir", dir}, &stdout); err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile(filepath.Join("testdata", "parts-inventory.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stdout.Bytes(), want) {
		t.Fatalf("inventory schema changed\ngot  %s\nwant %s", stdout.Bytes(), want)
	}
}

func TestPartsInventoryReportsMissingAndDuplicates(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"a", "b"} {
		copyPartFixture(t, dir, name+".sst", "gcp3.sst")
		copyPartFixture(t, dir, name+".sst.descriptor", "descriptor.json")
	}
	copyPartFixture(t, dir, "only-descriptor.sst.descriptor", "dense-descriptor.json")
	copyPartFixture(t, dir, "only-sst.sst", "dense.sst")
	var stdout bytes.Buffer
	if err := inventoryParts(t.Context(), []string{"-dir", dir}, &stdout); err == nil {
		t.Fatal("damaged inventory exited successfully")
	}
	var report partsReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	found := map[string]string{}
	for _, issue := range report.Issues {
		found[issue.Code] = issue.Name
		if issue.Code == "duplicate_part" && issue.Other != "a.sst" {
			t.Fatalf("duplicate does not identify original: %+v", issue)
		}
	}
	if len(report.Parts) != 4 || len(report.Issues) != 3 || found["missing_part"] != "only-descriptor.sst" || found["missing_descriptor"] != "only-sst.sst" || found["duplicate_part"] != "b.sst" {
		t.Fatalf("unexpected inventory report: %s", stdout.Bytes())
	}
}

func TestPartsInventoryAllowsExplicitLegacy(t *testing.T) {
	dir := t.TempDir()
	copyPartFixture(t, dir, "legacy.sst", "gcp3.sst")
	var stdout bytes.Buffer
	if err := inventoryParts(t.Context(), []string{"-dir", dir, "-allow-legacy"}, &stdout); err != nil {
		t.Fatal(err)
	}
	var report partsReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if len(report.Parts) != 1 || report.Parts[0].DigestStatus != statusComputed || report.Parts[0].Provenance != nil || len(report.Parts[0].Files) != 1 {
		t.Fatalf("legacy inventory made unsupported claims: %s", stdout.Bytes())
	}
}

func TestNativePartInventoryFromSnapshot(t *testing.T) {
	base := t.TempDir()
	export := filepath.Join(base, "export")
	if err := os.Mkdir(export, 0700); err != nil {
		t.Fatal(err)
	}
	copyPartFixture(t, export, "example.sst", "gcp3.sst")
	copyPartFixture(t, export, "example.sst.descriptor", "descriptor.json")
	root, err := os.OpenRoot(export)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	raw, err := root.ReadFile("example.sst.descriptor")
	if err != nil {
		t.Fatal(err)
	}
	d, err := v2part.ParseDescriptor(raw)
	if err != nil {
		t.Fatal(err)
	}
	receipt := v2convert.Receipt{
		Version: 1, Group: d.Scope.Group, Part: d.Scope.Part, Source: d.Source, Records: d.Coverage.Records,
		Files: []v2convert.File{
			{Name: "example.sst", Bytes: d.Bytes, SHA256: hex.EncodeToString(d.SHA256[:])},
			{Name: "example.sst.descriptor", Bytes: uint64(len(raw)), SHA256: fmt.Sprintf("%x", sha256.Sum256(raw))},
		},
	}
	seen := make(map[v2part.ID]bool)
	if _, err := v2part.Scan(t.Context(), root, "example.sst", d, func(row v2part.Row) error {
		k, err := v2part.Decode(row.Key)
		if err != nil {
			return err
		}
		if !seen[k.Metric] {
			seen[k.Metric] = true
			receipt.Names = append(receipt.Names, string(k.Metric))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(receipt)
	if err != nil {
		t.Fatal(err)
	}
	if err := root.WriteFile("receipt.json", data, 0600); err != nil {
		t.Fatal(err)
	}
	owner, saved := filepath.Join(base, "owner"), filepath.Join(base, "saved")
	if err := run([]string{"native", "bootstrap", "-from", export, "-root", owner}); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"native", "snapshot", "-root", owner, "-dest", saved}); err != nil {
		t.Fatal(err)
	}
	var actual, copied bytes.Buffer
	if err := inventoryParts(t.Context(), []string{"-native-root", owner}, &actual); err != nil {
		t.Fatal(err)
	}
	if err := inventoryParts(t.Context(), []string{"-native-root", saved}, &copied); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(actual.Bytes(), copied.Bytes()) {
		t.Fatal("snapshot inventory differs from the original owner")
	}
	var report partsReport
	if err := json.Unmarshal(actual.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if len(report.Parts) != 1 || len(report.Issues) != 0 || report.Bytes != d.Bytes {
		t.Fatalf("unexpected native inventory: %s", actual.Bytes())
	}
	p := report.Parts[0]
	digest, err := d.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if p.DigestStatus != statusVerified || p.DescriptorDigest != hex.EncodeToString(digest[:]) ||
		p.Encoding != d.Encoding || p.Identity.Group != string(d.Scope.Group) ||
		len(p.Files) != 1 || p.Files[0].SHA256 != receipt.Files[0].SHA256 {
		t.Fatalf("native inventory differs from converter receipt: %s", actual.Bytes())
	}
	if err := inventoryParts(t.Context(), []string{"-dir", export, "-native-root", owner}, &actual); err == nil {
		t.Fatal("directory inventory accepted an ambiguous native root")
	}
}
