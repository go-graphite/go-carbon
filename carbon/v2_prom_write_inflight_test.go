package carbon

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPrometheusWriteInflightConfig(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "carbon.conf")
	const config = `
[whisper]
enabled = false
[tcp]
enabled = false
[udp]
enabled = false
[pickle]
enabled = false
[grpc]
enabled = false
[carbonlink]
enabled = false
[carbonserver]
enabled = true
listen = "127.0.0.1:0"
[v2]
enabled = true
mode = "v2-only"
path = %q
[v2.prometheus]
listen = "127.0.0.1:0"
%s
`
	for _, tc := range []struct {
		name, setting string
		want          int
		wantBytes     int64
		wantError     string
	}{
		{name: "omitted", want: 32},
		{name: "positive", setting: "max-inflight-requests = 2000", want: 2000},
		{name: "zero", setting: "max-inflight-requests = 0", wantError: "max-inflight-requests"},
		{name: "negative", setting: "max-inflight-requests = -1", wantError: "max-inflight-requests"},
		{name: "noninteger", setting: "max-inflight-requests = 1.5", wantError: "max-inflight-requests"},
		{name: "bytes/positive", setting: "max-inflight-request-bytes = 4294967296", want: 32, wantBytes: 4294967296},
		{name: "bytes/zero", setting: "max-inflight-request-bytes = 0", want: 32},
		{name: "bytes/negative", setting: "max-inflight-request-bytes = -1", wantError: "max-inflight-request-bytes"},
		{name: "bytes/noninteger", setting: "max-inflight-request-bytes = 1.5", wantError: "max-inflight-request-bytes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, fmt.Appendf(nil, config, root, tc.setting), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := ReadConfig(path)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("expected a %s error, got %v", tc.wantError, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(cfg.unknownKeys) != 0 {
				t.Fatalf("unknown config keys: %v", cfg.unknownKeys)
			}
			if limit, err := cfg.V2.Prometheus.InflightRequestLimit(); err != nil || limit != tc.want {
				t.Fatalf("limit = %d, err = %v; want %d", limit, err, tc.want)
			}
			if limit, err := cfg.V2.Prometheus.InflightRequestBytesLimit(); err != nil || limit != tc.wantBytes {
				t.Fatalf("byte limit = %d, err = %v; want %d", limit, err, tc.wantBytes)
			}
		})
	}
}
