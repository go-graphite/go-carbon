package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/tsdb/index"
)

func TestRunVerify(t *testing.T) {
	id := ulid.ULID{15: 1}
	dir := filepath.Join(t.TempDir(), id.String())
	if err := os.MkdirAll(filepath.Join(dir, "chunks"), 0700); err != nil {
		t.Fatal(err)
	}
	meta, err := json.Marshal(map[string]any{"ulid": id, "version": 1, "minTime": 10, "maxTime": 11})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "meta.json"), meta, 0600); err != nil {
		t.Fatal(err)
	}
	w, err := index.NewWriter(t.Context(), filepath.Join(dir, "index"))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	var out, stderr bytes.Buffer
	if code := run(t.Context(), []string{"verify", "-tenant", "example", dir}, &out, &stderr); code != 0 || stderr.Len() != 0 {
		t.Fatalf("code = %d, stderr = %q", code, &stderr)
	}
	var report prompart.SourceReport
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	want := prompart.SourceReport{Tenant: "example", Block: id, MinTime: 10, MaxTime: 11}
	if report != want {
		t.Fatalf("report = %+v, want %+v", report, want)
	}
}

func TestRunVerifyErrors(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		name string
		args []string
		code int
		want string
	}{
		{"explicit mode required", []string{"-tenant", "example", dir}, 2, "Usage:"},
		{"tenant required", []string{"verify", dir}, 2, "Usage:"},
		{"single block", []string{"verify", "-tenant", "example", dir, dir}, 2, "Usage:"},
		{"empty directory argument", []string{"verify", "-tenant", "example", ""}, 2, "Usage:"},
		{"validation error", []string{"verify", "-tenant", "example", dir}, 1, "read meta.json"},
		{"whitespace tenant", []string{"verify", "-tenant", " ", dir}, 1, "tenant must be nonempty UTF-8"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, stderr bytes.Buffer
			code := run(t.Context(), tc.args, &out, &stderr)
			if code != tc.code || out.Len() != 0 || !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("code = %d, stdout = %q, stderr = %q", code, &out, &stderr)
			}
		})
	}
}
