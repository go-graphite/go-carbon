package carbon

import (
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
	// App.Start and ReloadConfig apply common.max-cpu process-wide. A serial
	// fixture must not leave the rest of the package on its one-CPU setting.
	cpus := runtime.GOMAXPROCS(0)
	t.Cleanup(func() { runtime.GOMAXPROCS(cpus) })
	path := TestConfig(root)
	cfg, err := ReadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Udp.Listen = "127.0.0.1:0"
	cfg.Tcp.Listen = "127.0.0.1:0"
	cfg.Pickle.Listen = "127.0.0.1:0"
	cfg.Grpc.Listen = "127.0.0.1:0"
	cfg.Carbonlink.Listen = "127.0.0.1:0"
	cfg.Carbonserver.Listen = "127.0.0.1:0"
	cfg.Pprof.Listen = "127.0.0.1:0"
	cfg.Buckyd.Bind = "127.0.0.1:0"
	return path, cfg
}
