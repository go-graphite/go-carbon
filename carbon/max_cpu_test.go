package carbon

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestMaxCPUStartup(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}
	restoreTestMaxCPU(t)
	const runtimeCPUs = 3
	root := t.TempDir()
	path := filepath.Join(root, "go-carbon.conf")
	for _, tc := range []struct {
		name, setting string
		wantCPU       int
		wantProcs     int
	}{
		{"omitted", "", 1, 1},
		{"zero", "max-cpu = 0", 0, runtimeCPUs},
		{"one", "max-cpu = 1", 1, 1},
		{"positive", "max-cpu = 2", 2, 2},
		{"negative", "max-cpu = -1", -1, runtimeCPUs},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := fmt.Sprintf(`
[common]
%s
[whisper]
enabled = false
data-dir = %q
[tcp]
enabled = false
[udp]
enabled = false
[pickle]
enabled = false
[carbonlink]
enabled = false
[grpc]
enabled = false
[carbonserver]
enabled = true
listen = "127.0.0.1:0"
`, tc.setting, root)
			if err := os.WriteFile(path, []byte(config), 0600); err != nil {
				t.Fatal(err)
			}
			runtime.GOMAXPROCS(runtimeCPUs)
			app := New(path)
			if err := app.ParseConfig(); err != nil {
				t.Fatal(err)
			}
			if got := app.Config.Common.MaxCPU; got != tc.wantCPU {
				t.Errorf("parsed max-cpu = %d, want %d", got, tc.wantCPU)
			}
			if got := runtime.GOMAXPROCS(0); got != runtimeCPUs {
				t.Errorf("config parse changed GOMAXPROCS to %d, want %d", got, runtimeCPUs)
			}
			if err := app.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(app.Stop)
			if got := runtime.GOMAXPROCS(0); got != tc.wantProcs {
				t.Errorf("startup GOMAXPROCS = %d, want %d", got, tc.wantProcs)
			}
		})
	}
}
