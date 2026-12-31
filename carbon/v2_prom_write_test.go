package carbon

import (
	"fmt"
	"io"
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
	if !cfg.PrometheusWritable() || cfg.PrometheusReadOnly() || len(cfg.unknownKeys) != 0 ||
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
	t.Cleanup(app.Stop)
	if app.Cache != nil || app.promWriteReceiver == nil || app.Carbonserver == nil {
		t.Fatalf("unexpected writable owner startup: cache=%p receiver=%p readers=%p",
			app.Cache, app.promWriteReceiver, app.Carbonserver)
	}
	if app.promBlockUpload != nil {
		t.Fatal("block upload listener started by default")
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

	uploadPath := "/api/v1/upload/block/01ARZ3NDEKTSV4RRFFQ69G5FAV/check"
	disabled, err := http.Get("http://" + app.promWriteReceiver.Addr().String() + uploadPath)
	if err != nil {
		t.Fatal(err)
	}
	disabled.Body.Close()
	if disabled.StatusCode != http.StatusNotFound {
		t.Fatalf("disabled upload route returned %s", disabled.Status)
	}

	options := &promBlockUploadConfig{Listen: "127.0.0.1:0"}
	if err := options.validate(); err == nil {
		t.Fatal("upload endpoint without an allowlist was accepted")
	}
	app.Stop()
	cfg.V2.Prometheus.BlockUpload = options
	options.Tenants = []string{"allowed"}
	app = New("")
	app.Config = cfg
	if err := app.Start(); err != nil {
		t.Fatal(err)
	}
	defer app.Stop()
	req, err := http.NewRequest(http.MethodGet, "http://"+app.promBlockUpload.http.Addr+uploadPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Scope-OrgID", "other")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != http.StatusBadRequest || string(body) != "block upload is disabled\n" {
		t.Fatalf("unlisted upload tenant returned %d %q, err=%v", res.StatusCode, body, err)
	}
}
