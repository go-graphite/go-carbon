package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunRejectsInvalidPlan(t *testing.T) {
	plan := filepath.Join(t.TempDir(), "plan.json")
	for _, tc := range []struct {
		input, match string
	}{
		{`{"Version":1,"Unrecognized":true}`, "unknown field"},
		{`{"Version":1} {"Version":1}`, "trailing data"},
		{`{"Version":1}`, "invalid checkpoint plan"},
	} {
		if err := os.WriteFile(plan, []byte(tc.input), 0600); err != nil {
			t.Fatal(err)
		}
		err := run(t.Context(), []string{"-checkpoint", "checkpoint", "-dest", "sealed", "-plan", plan})
		if err == nil || !strings.Contains(err.Error(), tc.match) {
			t.Fatalf("plan %s: got %v, want %s", tc.input, err, tc.match)
		}
	}
	err := run(t.Context(), []string{"-checkpoint", "checkpoint"})
	if err == nil || !strings.Contains(err.Error(), "usage:") {
		t.Fatalf("missing required flags: %v", err)
	}
}
