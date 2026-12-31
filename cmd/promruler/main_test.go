package main

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/common/model"

	"github.com/go-graphite/go-carbon/internal/promruler/rulesapi"
)

func TestLoadLimits(t *testing.T) {
	const input = `example:
  max_groups: 0
  min_interval: 30s
  name_validation: utf8
  namespaces:
    demo:
      max_rules: 2
  protected_namespaces: [demo, second]
`
	path := filepath.Join(t.TempDir(), "limits.yaml")
	if err := os.WriteFile(path, []byte(input), 0o600); err != nil {
		t.Fatal(err)
	}
	limits, err := loadLimits(path)
	if err != nil {
		t.Fatal(err)
	}
	base := rulesapi.Limits{
		MaxGroups: 0, MaxRules: rulesapi.DefaultLimits().MaxRules,
		MinInterval: 30 * time.Second, Validation: model.UTF8Validation,
	}
	demo := base
	demo.MaxRules, demo.Protected = 2, true
	second := base
	second.Protected = true
	for _, tc := range []struct {
		tenant, namespace string
		want              rulesapi.Limits
	}{
		{"example", "", base},
		{"example", "demo", demo},
		{"example", "second", second},
		{"another", "demo", rulesapi.DefaultLimits()},
	} {
		if got := limits(tc.tenant, tc.namespace); got != tc.want {
			t.Errorf("%s/%s limits = %+v, want %+v", tc.tenant, tc.namespace, got, tc.want)
		}
	}
}

func TestConfigRejectsNonLoopback(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "unused")
	for _, listen := range []string{"0.0.0.0:0", "[::]:0", "localhost:0", "127.0.0.1"} {
		err := run(t.Context(), []string{"config", "-bucket-dir", dir, "-listen", listen}, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "-listen must be a loopback IP address and port") {
			t.Errorf("listen %q: %v", listen, err)
		}
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("invalid configuration touched the bucket: %v", err)
	}
}

func TestConfigS3Flags(t *testing.T) {
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "exactly one"},
		{[]string{"-bucket-dir", "unused", "-bucket", "example"}, "exactly one"},
		{[]string{"-bucket-dir", "unused", "-storage-prefix", "Rules"}, "options require -bucket"},
		{[]string{"-bucket-dir", "unused", "-s3-path-style"}, "options require -bucket"},
		{[]string{"-bucket", "example", "-s3-endpoint", "https://user@example.invalid"}, "must be an HTTP(S) URL"},
		{[]string{"-bucket", "example"}, "requires -s3-region"},
	} {
		err := run(t.Context(), append([]string{"config"}, tc.args...), io.Discard)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v: %v, want %q", tc.args, err, tc.want)
		}
	}
}

func TestEvaluateWriteBatchLimits(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "exactly one"},
		{[]string{"-write-batch-samples=0"}, "exactly one"},
		{[]string{"-write-batch-samples=2"}, "exactly one"},
		{[]string{"-write-batch-samples=-1"}, "-write-batch-samples must be nonnegative"},
		{[]string{"-write-batch-bytes=0"}, "-write-batch-bytes must be positive"},
		{[]string{"-write-batch-bytes=-1"}, "-write-batch-bytes must be positive"},
	} {
		err := run(t.Context(), append([]string{"evaluate"}, tc.args...), io.Discard)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v: %v, want %q", tc.args, err, tc.want)
		}
	}
}
