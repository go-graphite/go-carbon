package carbon

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
)

func TestPrometheusWritableConfigAndListener(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "carbon.conf")
	text := fmt.Sprintf(`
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
tenant-header = "X-Test-Tenant"
max-message-size = 1048576
max-label-names-per-series = 100
out-of-order-time-window = "1m"
`, filepath.Join(root, "owner"))
	if err := os.WriteFile(path, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := ReadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.PrometheusWritable() || cfg.promReadOnly() || len(cfg.unknownKeys) != 0 ||
		cfg.V2.Prometheus.TenantHeader != "X-Test-Tenant" || cfg.V2.Prometheus.MaxMessageSize != 1048576 ||
		cfg.V2.Prometheus.MaxLabels != 100 {
		t.Fatalf("unexpected writable config: %+v, unknown keys %v", cfg.V2, cfg.unknownKeys)
	}
	cfg.V2.Mode = "classic"
	if err := validateV2Config(cfg); err == nil {
		t.Fatal("enabled a write listener without v2-only mode")
	}
	cfg.V2.Mode = "v2-only"
	cfg.V2.PromReadOnly = true
	if err := validateV2Config(cfg); err == nil {
		t.Fatal("combined read-only and writable modes")
	}
	cfg.V2.PromReadOnly = false
	app := New(path)
	app.Config = cfg
	if err := app.Start(); err != nil {
		t.Fatal(err)
	}
	defer app.Stop()
	if app.Cache != nil || app.promWriteReceiver == nil || app.Carbonserver == nil {
		t.Fatalf("unexpected writable owner startup: cache=%p receiver=%p readers=%p",
			app.Cache, app.promWriteReceiver, app.Carbonserver)
	}
	resp, err := http.Get("http://" + app.promWriteReceiver.Addr().String() + "/ready")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("readiness returned %s", resp.Status)
	}
	now := time.Now().UnixMilli()
	write := func(metric string) error {
		t.Helper()
		rejected, err := app.promWriteOwner.AppendPrometheus(t.Context(), "test", []prom.WriteSeries{{
			Name: string(prom.AppendValidatedName(nil, "test", metric, nil)),
			Data: []points.Point{{Timestamp: now, Value: 1}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		return rejected
	}
	if err := write("first"); err != nil {
		t.Fatal(err)
	}
	reload := func(toml string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(toml), 0600); err != nil {
			t.Fatal(err)
		}
		if err := app.ReloadConfig(); err != nil {
			t.Fatal(err)
		}
	}
	limited := text + "\n[v2.prometheus.limits]\nmax_global_series_per_user = 1\n"
	reload(limited)
	if err := write("second"); err == nil {
		t.Fatal("SIGHUP reload handler did not count the series written before enabling limits")
	}
	reload(text)
	if err := write("second"); err != nil {
		t.Fatal(err)
	}
	reload(limited)
	if err := write("third"); err == nil {
		t.Fatal("SIGHUP reload handler did not enforce the re-enabled limit")
	}

}
