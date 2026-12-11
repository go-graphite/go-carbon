package prom

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPromQueryLimitOverrides(t *testing.T) {
	path := filepath.Join(t.TempDir(), "limits.toml")
	for _, tc := range []struct {
		name, toml, wantErr string
	}{
		{name: "inherit and disable", toml: "[overrides.demo]\nmax_fetched_chunks_per_query = 0\nmax_samples_per_query = 5\n"},
		{name: "unknown", toml: "[overrides.demo]\nmax_series = 1\n", wantErr: "unknown tenant limit keys"},
		{name: "negative", toml: "[overrides.demo]\nmax_samples_per_query = -2\n", wantErr: "max_samples_per_query must be non-negative"},
		{name: "type", toml: "[overrides.demo]\nmax_fetched_series_per_query = \"many\"\n", wantErr: "tenant \"demo\""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(tc.toml), 0600); err != nil {
				t.Fatal(err)
			}
			defaults := QueryLimits{MaxFetchedSeries: 3, MaxFetchedChunks: 7, MaxSamples: 13}
			policy, err := LoadQueryLimitPolicy(defaults, path)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("load error = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if other := policy.ForTenant("other"); other != defaults {
				t.Fatalf("default limits = %+v, want %+v", other, defaults)
			}
			if got, want := policy.ForTenant("demo"), (QueryLimits{MaxFetchedSeries: 3, MaxSamples: 5}); got != want {
				t.Fatalf("tenant limits = %+v, want %+v", got, want)
			}
		})
	}
}
