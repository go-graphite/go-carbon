package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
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
