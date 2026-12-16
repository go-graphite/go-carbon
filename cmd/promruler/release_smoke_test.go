package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
	"github.com/go-graphite/go-carbon/internal/promruler/ruler"
	"github.com/go-graphite/go-carbon/internal/promruler/rulesapi"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
	"github.com/golang/snappy"
	"github.com/prometheus/alertmanager/notify/webhook"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/prompb"
)

var releaseSmokeBins = flag.String("prom-release-smoke-bin-dir", "", "directory containing the two release executables")

func TestPromReleaseSmoke(t *testing.T) {
	binDir := *releaseSmokeBins
	if binDir == "" {
		t.Skip("run make prom-release-smoke to supply the binary pair")
	}
	const (
		tenant    = "smoke"
		alertName = "ReleaseSmokeHigh"
		alertPath = "/alertmanager/api/v2/alerts"
	)
	ctx, cancel := context.WithTimeout(t.Context(), 7*time.Second)
	defer cancel()
	client := &http.Client{Timeout: time.Second}
	t.Cleanup(client.CloseIdleConnections)
	writeURL, readOrigin := startReleaseBackend(t)
	seedReleaseSeries(t, ctx, client, writeURL)

	ruleBucket := t.TempDir()
	rules, err := rulestore.OpenFilesystem(ruleBucket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rules.Close() })
	rulesHandler := rulesapi.New(rulestore.Store{Bucket: rules}, rulesapi.Options{})
	for _, name := range []string{"recording.yaml", "alerting.yaml"} {
		req := httptest.NewRequest(http.MethodPost, rulesapi.Path+"/release", bytes.NewReader(releaseFixture(t, filepath.Join("testdata", "release", name))))
		req.Header.Set(rulesapi.TenantHeader, tenant)
		res := httptest.NewRecorder()
		rulesHandler.ServeHTTP(res, req)
		if res.Code != http.StatusAccepted {
			t.Fatalf("load %s: HTTP %d: %s", name, res.Code, res.Body)
		}
	}

	var deliveries atomic.Int32
	firstDelivery := make(chan error, 1)
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		count := deliveries.Add(1)
		var message webhook.Message
		err := json.NewDecoder(req.Body).Decode(&message)
		if err == nil && (req.Method != http.MethodPost || req.URL.Path != "/notify" ||
			message.Data == nil || message.Receiver != "release-webhook" || message.Status != "firing" ||
			len(message.Alerts) != 1 || message.Alerts[0].Labels["alertname"] != alertName ||
			message.Alerts[0].Labels["source"] != "fixture" || message.Alerts[0].Labels["severity"] != "smoke") {
			err = fmt.Errorf("unexpected webhook %s %s: %+v", req.Method, req.URL.Path, message.Data)
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
		} else {
			w.WriteHeader(http.StatusNoContent)
		}
		if count == 1 {
			firstDelivery <- err
		}
	}))
	t.Cleanup(sink.Close)

	alertBucket := t.TempDir()
	bucket, err := alertstore.OpenFilesystem(alertBucket, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bucket.Close() })
	config := releaseFixture(t, "../promalertmanager/testdata/release/alertmanager.yaml")
	config = bytes.ReplaceAll(config, []byte("${RELEASE_WEBHOOK_URL}"), []byte(sink.URL+"/notify"))
	if err := (alertstore.Store{Bucket: bucket}).PutConfig(ctx, alertstore.Config{Tenant: tenant, RawConfig: string(config)}); err != nil {
		t.Fatal(err)
	}
	am, stopAM := startReleaseCommand(t, ctx, filepath.Join(binDir, "promalertmanager"),
		"serve", "-bucket-dir", alertBucket, "-tenants", tenant, "-listen", "127.0.0.1:0",
		"-shadow-webhook-address", strings.TrimPrefix(sink.URL, "http://"))
	awaitRelease(t, ctx, "Alertmanager tenant readiness", func() bool {
		status, _ := releaseGet(t, ctx, client, am+"/ready", tenant)
		return status == http.StatusOK
	})

	notificationFile := filepath.Join(t.TempDir(), "notify.yaml")
	if err := os.WriteFile(notificationFile, []byte("alertmanager_url: "+am+"/alertmanager\nnotification_timeout: 1s\n"), 0600); err != nil {
		t.Fatal(err)
	}
	// Resend delay also governs alert expiry. Leave room for process startup
	// and recovery without letting the old Alertmanager entry expire.
	args := []string{"evaluate", "-bucket-dir", ruleBucket, "-tenant", tenant, "-listen", "127.0.0.1:0",
		"-query-url", readOrigin + "/api/v1/query", "-write-url", writeURL, "-read-url", readOrigin + "/api/v1/read",
		"-notification-config", notificationFile, "-query-offset", "0s", "-for-grace-period", "100ms",
		"-resend-delay", "1s", "-request-timeout", "1s"}
	rulerBin := filepath.Join(binDir, "promruler")
	evaluator, stop := startReleaseCommand(t, ctx, rulerBin, args...)

	awaitRelease(t, ctx, "pending alert from the for rule", func() bool {
		return !releaseRulerActiveAt(t, ctx, client, evaluator, tenant, alertName, "pending").IsZero()
	})
	if got := deliveries.Load(); got != 0 {
		t.Fatalf("received %d notifications while the alert was pending", got)
	}
	awaitRelease(t, ctx, "recording writeback", func() bool {
		return len(releaseQuery(t, ctx, client, readOrigin, tenant, "release_smoke_double")) > 0
	})
	recorded := releaseQuery(t, ctx, client, readOrigin, tenant, "release_smoke_double")
	if len(recorded) != 1 || recorded[0].Value != 14 || recorded[0].Metric["source"] != "fixture" {
		t.Fatalf("recording result = %v, want one value 14 with source=fixture", recorded)
	}
	other := releaseQuery(t, ctx, client, readOrigin, "other", "release_smoke_input")
	if len(other) != 1 || other[0].Value != 1 {
		t.Fatalf("second tenant input = %v, want one value 1", other)
	}
	if leaked := releaseQuery(t, ctx, client, readOrigin, "other", "release_smoke_double"); len(leaked) != 0 {
		t.Fatalf("recording writeback leaked into second tenant: %v", leaked)
	}
	select {
	case err := <-firstDelivery:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("firing webhook did not reach the receiver")
	}
	firstAt := releaseRulerActiveAt(t, ctx, client, evaluator, tenant, alertName, "firing")
	if firstAt.IsZero() {
		t.Fatal("ruler reports no firing alert after webhook delivery")
	}

	currentAlert := func() releaseAMAlert {
		t.Helper()
		status, body := releaseGet(t, ctx, client, am+alertPath, tenant)
		var alerts []releaseAMAlert
		if status != http.StatusOK {
			t.Fatalf("Alertmanager alert status: HTTP %d: %s", status, body)
		}
		if err := json.Unmarshal(body, &alerts); err != nil {
			t.Fatal(err)
		}
		if len(alerts) != 1 || alerts[0].Labels["alertname"] != alertName || alerts[0].Status.State != "active" ||
			alerts[0].Fingerprint == "" || alerts[0].UpdatedAt.IsZero() {
			t.Fatalf("unexpected Alertmanager alerts: %s", body)
		}
		return alerts[0]
	}
	stop()
	before := currentAlert()

	evaluator, stopRestarted := startReleaseCommand(t, ctx, rulerBin, args...)
	awaitRelease(t, ctx, "firing alert restored from ALERTS_FOR_STATE", func() bool {
		restored := releaseRulerActiveAt(t, ctx, client, evaluator, tenant, alertName, "firing")
		if restored.IsZero() {
			return false
		}
		// The rule engine persists activation at whole-second precision.
		if want := firstAt.Truncate(time.Second); !restored.Equal(want) {
			t.Fatalf("restore alert activation: got %s, want %s", restored, want)
		}
		return true
	})
	awaitRelease(t, ctx, "Alertmanager receives an update after evaluator restart", func() bool {
		after := currentAlert()
		if after.Fingerprint != before.Fingerprint {
			t.Fatalf("Alertmanager fingerprint changed on restart: %q to %q", before.Fingerprint, after.Fingerprint)
		}
		return after.UpdatedAt.After(before.UpdatedAt)
	})
	// Give the dispatcher two group intervals to deliver any duplicate.
	select {
	case <-time.After(400 * time.Millisecond):
	case <-ctx.Done():
		t.Fatal("deadline reached before the duplicate notification check")
	}
	stopRestarted()
	stopAM()
	sink.Close()
	if got := deliveries.Load(); got != 1 {
		t.Fatalf("received %d webhook requests across the restart, want 1", got)
	}
}

type releaseAMAlert struct {
	Labels      map[string]string `json:"labels"`
	Fingerprint string            `json:"fingerprint"`
	UpdatedAt   time.Time         `json:"updatedAt"`
	Status      struct {
		State string `json:"state"`
	} `json:"status"`
}

func releaseRulerActiveAt(t *testing.T, ctx context.Context, client *http.Client, origin, tenant, name, state string) time.Time {
	t.Helper()
	status, body := releaseGet(t, ctx, client, origin+ruler.AlertsPath, tenant)
	var reply struct {
		Data struct {
			Alerts []struct {
				Labels   map[string]string `json:"labels"`
				ActiveAt time.Time         `json:"activeAt"`
				State    string            `json:"state"`
			} `json:"alerts"`
		} `json:"data"`
	}
	if status != http.StatusOK {
		t.Fatalf("ruler alert status: HTTP %d: %s", status, body)
	}
	if err := json.Unmarshal(body, &reply); err != nil {
		t.Fatal(err)
	}
	for _, alert := range reply.Data.Alerts {
		if alert.Labels["alertname"] == name && alert.State == state {
			return alert.ActiveAt
		}
	}
	return time.Time{}
}

func releaseFixture(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func seedReleaseSeries(t *testing.T, ctx context.Context, client *http.Client, endpoint string) {
	t.Helper()
	var byTenant map[string][]prompb.TimeSeries
	if err := json.Unmarshal(releaseFixture(t, "testdata/release/series.json"), &byTenant); err != nil {
		t.Fatal(err)
	}
	ts := time.Now().Add(-time.Second).UnixMilli()
	for tenant, series := range byTenant {
		for i := range series {
			for j := range series[i].Samples {
				series[i].Samples[j].Timestamp = ts
			}
		}
		wire, err := (&prompb.WriteRequest{Timeseries: series}).Marshal()
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(snappy.Encode(nil, wire)))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set(rulesapi.TenantHeader, tenant)
		req.Header.Set("Content-Type", "application/x-protobuf")
		req.Header.Set("Content-Encoding", "snappy")
		req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
		if status, body := releaseRequest(t, client, req); status/100 != 2 {
			t.Fatalf("seed tenant %s: HTTP %d: %s", tenant, status, body)
		}
	}
}

func releaseQuery(t *testing.T, ctx context.Context, client *http.Client, origin, tenant, expr string) model.Vector {
	t.Helper()
	form := url.Values{"query": {expr}, "time": {time.Now().UTC().Format(time.RFC3339Nano)}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+"/api/v1/query", strings.NewReader(form.Encode()))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(rulesapi.TenantHeader, tenant)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	status, body := releaseRequest(t, client, req)
	if status != http.StatusOK {
		t.Fatalf("query %s as %s: HTTP %d: %s", expr, tenant, status, body)
	}
	var reply struct {
		Data struct {
			Result model.Vector `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &reply); err != nil {
		t.Fatal(err)
	}
	return reply.Data.Result
}

func releaseGet(t *testing.T, ctx context.Context, client *http.Client, endpoint, tenant string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(rulesapi.TenantHeader, tenant)
	return releaseRequest(t, client, req)
}

func releaseRequest(t *testing.T, client *http.Client, req *http.Request) (int, []byte) {
	t.Helper()
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, body
}

func awaitRelease(t *testing.T, ctx context.Context, what string, ready func() bool) {
	t.Helper()
	ticks := time.NewTicker(20 * time.Millisecond)
	defer ticks.Stop()
	for ctx.Err() == nil {
		if ready() {
			return
		}
		select {
		case <-ctx.Done():
		case <-ticks.C:
		}
	}
	t.Fatalf("waiting for %s: %v", what, ctx.Err())
}

// Use each CLI's bound address rather than reserving a port before launch.
func startReleaseCommand(t *testing.T, ctx context.Context, binary string, args ...string) (string, func()) {
	t.Helper()
	log, err := os.Create(filepath.Join(t.TempDir(), "command.log"))
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(binary, args...)
	cmd.Stdout, cmd.Stderr = log, log
	err = cmd.Start()
	_ = log.Close()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%s %s pid %d", filepath.Base(binary), args[0], cmd.Process.Pid)
	done := make(chan struct{})
	var waitErr error
	go func() {
		defer close(done)
		waitErr = cmd.Wait()
	}()
	stopped := false
	stop := func() {
		t.Helper()
		if stopped {
			return
		}
		stopped = true
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
		case <-time.After(time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Errorf("%s did not stop after SIGTERM", binary)
		}
		if waitErr != nil {
			t.Errorf("%s exited: %v", binary, waitErr)
		}
	}
	t.Cleanup(func() {
		stop()
		if t.Failed() {
			t.Logf("%s output:\n%s", binary, releaseFixture(t, log.Name()))
		}
	})

	var address string
	awaitRelease(t, ctx, binary+" listener", func() bool {
		select {
		case <-done:
			t.Fatalf("%s exited before listen: %v", binary, waitErr)
		default:
		}
		for line := range strings.SplitSeq(string(releaseFixture(t, log.Name())), "\n") {
			raw, ok := strings.CutPrefix(line, "Listening on ")
			if !ok {
				continue
			}
			host, _, err := net.SplitHostPort(raw)
			if err == nil && host == "127.0.0.1" {
				address = raw
				return true
			}
		}
		return false
	})
	return "http://" + address, stop
}
