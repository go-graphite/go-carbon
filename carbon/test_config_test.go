package carbon

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func testConfig(t testing.TB, root string) string {
	t.Helper()
	path, cfg := readTestConfig(t, root)
	writeSharedConfig(t, path, cfg)
	return path
}

func readTestConfig(t testing.TB, root string) (string, *Config) {
	t.Helper()
	restoreTestMaxCPU(t)
	cfg, err := ReadConfig("")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Cache.autoMaxSize = false
	cfg.Whisper.DataDir = root
	cfg.Whisper.SchemasFilename = filepath.Join(root, "schemas.conf")
	const schema = "[default]\npriority = 1\npattern = .*\nretentions = 60:43200,3600:43800\n"
	if err := os.WriteFile(cfg.Whisper.SchemasFilename, []byte(schema), 0600); err != nil {
		t.Fatal(err)
	}
	setTestListenerPorts(cfg)
	return filepath.Join(root, "go-carbon.conf"), cfg
}

func restoreTestMaxCPU(t testing.TB) {
	t.Helper()
	// App.Start and ReloadConfig apply common.max-cpu process-wide.
	cpus := runtime.GOMAXPROCS(0)
	t.Cleanup(func() { runtime.GOMAXPROCS(cpus) })
}

func setTestListenerPorts(cfg *Config) {
	cfg.Udp.Listen = "127.0.0.1:0"
	cfg.Tcp.Listen = "127.0.0.1:0"
	cfg.Pickle.Listen = "127.0.0.1:0"
	cfg.Grpc.Listen = "127.0.0.1:0"
	cfg.Carbonlink.Listen = "127.0.0.1:0"
	cfg.Carbonserver.Listen = "127.0.0.1:0"
	cfg.Pprof.Listen = "127.0.0.1:0"
	cfg.Buckyd.Bind = "127.0.0.1:0"
}
