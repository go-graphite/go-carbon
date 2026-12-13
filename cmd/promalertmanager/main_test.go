package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertsapi"
)

func TestCheckStateUsesBucketReadOnly(t *testing.T) {
	dir := t.TempDir()
	checkpoint := filepath.Join(dir, "alertmanager", "Tenant", "fullstate")
	if err := os.MkdirAll(filepath.Dir(checkpoint), 0750); err != nil {
		t.Fatal(err)
	}
	raw := []byte{0x0a, 0x00}
	if err := os.WriteFile(checkpoint, raw, 0400); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	ctx := context.Background()
	args := []string{"check-state", "-bucket-dir", dir, "-tenant", "Tenant"}
	if err := run(ctx, args, &out, io.Discard); err != nil {
		t.Fatal(err)
	}
	var summary alertsapi.StateSummary
	if err := json.Unmarshal(out.Bytes(), &summary); err != nil || summary.Tenant != "Tenant" || summary.Parts != 0 {
		t.Fatalf("check-state output %q: %v", out.String(), err)
	}
	after, err := os.ReadFile(checkpoint)
	if err != nil || !bytes.Equal(raw, after) {
		t.Fatalf("check-state changed the checkpoint: %x %v", after, err)
	}
	args[len(args)-1] = "tenant"
	if err := run(ctx, args, &out, io.Discard); err == nil {
		t.Fatal("check-state opened the wrong case")
	}
}

func TestConfigCommandRejectsExternalListener(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "bucket")
	args := []string{"config", "-bucket-dir", dir, "-listen", "0.0.0.0:0"}
	if err := run(context.Background(), args, io.Discard, io.Discard); err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("invalid flags touched bucket: %v", err)
	}
}
