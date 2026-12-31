package rulenotify

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/rules"

	"github.com/go-graphite/go-carbon/internal/promruler/rulesapi"
)

type observed struct {
	tenant, authorization, path, contentType string
	alerts                                   []struct {
		Labels, Annotations map[string]string
		StartsAt, EndsAt    time.Time
		GeneratorURL        string
	}
}

func receive(t *testing.T, requests <-chan observed) observed {
	t.Helper()
	select {
	case req := <-requests:
		return req
	case <-time.After(2 * time.Second):
		t.Fatal("no alert notification")
		return observed{}
	}
}

func record(t *testing.T, r *http.Request) observed {
	t.Helper()
	req := observed{
		tenant: r.Header.Get(rulesapi.TenantHeader), authorization: r.Header.Get("Authorization"),
		path: r.URL.Path, contentType: r.Header.Get("Content-Type"),
	}
	if err := json.NewDecoder(r.Body).Decode(&req.alerts); err != nil {
		t.Error(err)
	}
	return req
}

func TestTenantAuthenticationAndWire(t *testing.T) {
	requests := make(chan observed, 2)
	receiver := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- record(t, r)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer receiver.Close()
	dir := t.TempDir()
	write := func(name string, data []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("ca.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: receiver.Certificate().Raw}))
	write("user", []byte("fixture"))
	write("password", []byte("secret"))
	write("token", []byte("fixture-token\n"))

	tick := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		owner, config, auth string
		resolved            bool
	}{
		{"first", "basic_auth:\n  username_file: user\n  password_file: password\n", "Basic Zml4dHVyZTpzZWNyZXQ=", false},
		{"second", "authorization:\n  credentials_file: token\n", "Bearer fixture-token", true},
	} {
		t.Run(tc.owner, func(t *testing.T) {
			write("notify.yaml", []byte("alertmanager_url: "+receiver.URL+"/alerts\n"+
				"external_url: https://ruler.example.invalid/prometheus/\n"+
				"tls_config:\n  ca_file: ca.pem\n"+tc.config))
			cfg, err := Load(filepath.Join(dir, "notify.yaml"))
			if err != nil {
				t.Fatal(err)
			}
			n, err := NewTenant(tc.owner, cfg, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer n.Close()
			alert := &rules.Alert{
				Labels:      labels.FromStrings("alertname", "Probe", rulesapi.TenantHeader, "label-owner"),
				Annotations: labels.FromStrings("summary", "example"),
				FiredAt:     tick.Add(-time.Minute), LastSentAt: tick, ValidUntil: tick.Add(4 * time.Minute),
			}
			end := tick.Add(5 * time.Minute)
			if tc.resolved {
				alert.ResolvedAt, end = tick, tick
			}
			n.Notify()(t.Context(), "up == 0", alert)
			req := receive(t, requests)
			if req.tenant != tc.owner || req.authorization != tc.auth || req.path != "/alerts/api/v2/alerts" ||
				req.contentType != "application/json" || len(req.alerts) != 1 {
				t.Fatalf("unexpected request: %+v", req)
			}
			got := req.alerts[0]
			if !got.StartsAt.Equal(alert.FiredAt) || !got.EndsAt.Equal(end) ||
				got.Labels[rulesapi.TenantHeader] != "label-owner" || got.Annotations["summary"] != "example" ||
				got.GeneratorURL != "https://ruler.example.invalid/prometheus/graph?g0.expr=up+%3D%3D+0&g0.tab=1" {
				t.Fatalf("unexpected alert: %+v", got)
			}
		})
	}
}

func TestQueueDropsOldestAndRecoversFrom503(t *testing.T) {
	requests := make(chan observed, 8)
	release := make(chan struct{})
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req := record(t, r)
		requests <- req
		if req.alerts[0].Labels["alertname"] == "in-flight" {
			select {
			case <-release:
			case <-r.Context().Done():
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()
	cfg := defaults()
	cfg.AlertmanagerURL, cfg.QueueCapacity, cfg.MaxBatchSize = receiver.URL, 2, 1
	n, err := NewTenant("owner", cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()

	alert := func(name string) *rules.Alert {
		return &rules.Alert{Labels: labels.FromStrings("alertname", name)}
	}
	n.Notify()(t.Context(), "up", alert("in-flight"))
	receive(t, requests)
	n.Notify()(t.Context(), "up", alert("old"), alert("new-1"), alert("new-2"))
	n.Notify()(t.Context(), "up", alert("new-3"))
	metrics := httptest.NewRecorder()
	n.MetricsHandler().ServeHTTP(metrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	data, err := io.ReadAll(metrics.Result().Body)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `prometheus_notifications_dropped_total{alertmanager="`+receiver.URL+`/api/v2/alerts"} 2`) {
		t.Fatalf("missing drop count: %s", data)
	}
	close(release)
	for _, name := range []string{"new-2", "new-3"} {
		if got := receive(t, requests).alerts[0].Labels["alertname"]; got != name {
			t.Fatalf("received %q, want %q", got, name)
		}
	}
}

type fakeResolver struct {
	ips []net.IPAddr
	srv []*net.SRV
	err error
}

func (r fakeResolver) LookupIPAddr(context.Context, string) ([]net.IPAddr, error) {
	return r.ips, r.err
}

func (r fakeResolver) LookupSRV(context.Context, string, string, string) (string, []*net.SRV, error) {
	return "", r.srv, r.err
}

func TestDNSRefresh(t *testing.T) {
	tg := []target{{address: "static:9093"}, {mode: "dns", host: "receiver.test", port: "9093"}}
	addr := func(update targetUpdate) []string {
		var out []string
		for _, group := range update["config-1"] {
			for _, target := range group.Targets {
				out = append(out, string(target["__address__"]))
			}
		}
		return out
	}
	refresh := func(r fakeResolver) targetUpdate {
		return dnsTargets(t.Context(), tg, r, time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)))
	}
	for i, ip := range []string{"127.0.0.1", "::1"} {
		update := refresh(fakeResolver{ips: []net.IPAddr{{IP: net.ParseIP(ip)}}})
		if got, want := addr(update), []string{net.JoinHostPort(ip, "9093")}; !reflect.DeepEqual(got, want) || len(update) != 1 {
			t.Fatalf("snapshot %d: %v, want %v", i, update, want)
		}
	}
	if got := refresh(fakeResolver{err: errors.New("temporary DNS failure")}); len(got) != 0 {
		t.Fatalf("transient error overwrote the current target set: %v", got)
	}
	if got := refresh(fakeResolver{err: &net.DNSError{IsNotFound: true}}); len(got) != 1 || len(addr(got)) != 0 {
		t.Fatalf("NXDOMAIN did not clear the target set: %v", got)
	}
	r := fakeResolver{srv: []*net.SRV{{Target: "backend.test.", Port: 9093}, {Target: "."}},
		ips: []net.IPAddr{{IP: net.ParseIP("127.0.0.2")}}}
	for _, tc := range []struct{ mode, port, want string }{
		{"dnssrv", "", "127.0.0.2:9093"},
		{"dnssrvnoa", "1234", "backend.test.:1234"},
	} {
		got, err := (target{mode: tc.mode, host: "_am._tcp.service.test", port: tc.port}).resolve(t.Context(), r)
		if err != nil || !slices.Equal(got, []string{tc.want}) {
			t.Fatalf("%s addresses = %v, %v", tc.mode, got, err)
		}
	}
}
