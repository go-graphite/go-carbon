package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadFederationGrants(t *testing.T) {
	path := filepath.Join(t.TempDir(), "grants.yaml")
	for _, tc := range []struct {
		yaml  string
		valid bool
	}{
		{"owner: [a, b]", true},
		{"owner: [a, 'b|c']", false},
		{"owner: ['']", false},
		{"'': [a]", false},
		{"owner: [a]\nowner: [b]", false},
		{"owner: [a]\n---\nowner: [b]", false},
	} {
		if err := os.WriteFile(path, []byte(tc.yaml), 0o600); err != nil {
			t.Fatal(err)
		}
		grants, err := loadFederationGrants(true, path)
		if (err == nil) != tc.valid {
			t.Fatalf("grants %q: %v", tc.yaml, err)
		}
		if tc.valid && (!grants.Allows("owner", []string{"a", "b"}) ||
			grants.Allows("owner", []string{"a", "c"}) || grants.Allows("other", []string{"a"})) {
			t.Fatalf("incorrect grants: %v", grants)
		}
	}
	if _, err := loadFederationGrants(false, path); err == nil {
		t.Fatal("configured grants without federation were accepted")
	}
}
