package rulenotify

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/rules"

	"github.com/go-graphite/go-carbon/internal/promruler/rulelease"
)

func TestQueuedAlertsAreFencedPerGroup(t *testing.T) {
	requests := make(chan observed, 4)
	unblock := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := record(t, r)
		requests <- got
		if got.alerts[0].Labels["alertname"] == "in-flight" {
			select {
			case <-unblock:
			case <-r.Context().Done():
			}
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(server.Close)

	cfg := defaults()
	cfg.AlertmanagerURL = server.URL
	cfg.Timeout = time.Second
	n, err := NewTenant("tenant", cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Close)
	ctx := t.Context()
	old := rulelease.Token{Key: "changing", Owner: "first", Epoch: 1}
	next := rulelease.Token{Key: "changing", Owner: "second", Epoch: 2}
	other := rulelease.Token{Key: "independent", Owner: "first", Epoch: 1}
	var epoch atomic.Uint64
	epoch.Store(1)
	deadline := time.Now().Add(time.Hour)
	n.ownership = func(_ context.Context, token rulelease.Token) (time.Time, error) {
		if token == other || token.Key == old.Key && token.Epoch == epoch.Load() {
			return deadline, nil
		}
		return time.Time{}, rulelease.ErrExpired
	}

	tick := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	send := func(token rulelease.Token, name string, resolved bool) error {
		alert := &rules.Alert{
			Labels: labels.FromStrings("alertname", name), Annotations: labels.FromStrings("summary", "example"),
			FiredAt: tick.Add(-time.Minute), LastSentAt: tick, ValidUntil: tick.Add(4 * time.Minute),
		}
		if resolved {
			alert.ResolvedAt = tick
		}
		var pending Pending
		n.Notify()(pending.Context(ctx), "up == 0", alert)
		return n.EnqueueOwned(ctx, token, pending)
	}
	mustSend := func(token rulelease.Token, name string, resolved bool) {
		t.Helper()
		if err := send(token, name, resolved); err != nil {
			t.Fatal(err)
		}
	}

	mustSend(old, "in-flight", false)
	receive(t, requests)
	mustSend(old, "stale-firing", false)
	mustSend(old, "stale-resolution", true)
	mustSend(other, "unrelated", true)
	epoch.Store(2)
	if err := send(old, "already-demoted", false); !errors.Is(err, rulelease.ErrExpired) {
		t.Fatalf("demoted enqueue: %v", err)
	}
	mustSend(next, "successor-firing", false)
	close(unblock)

	got := receive(t, requests)
	if len(got.alerts) != 2 {
		t.Fatalf("queued alerts = %+v", got.alerts)
	}
	unrelated, firing := got.alerts[0], got.alerts[1]
	if unrelated.Labels["alertname"] != "unrelated" || !unrelated.EndsAt.Equal(tick) ||
		firing.Labels["alertname"] != "successor-firing" || !firing.EndsAt.Equal(tick.Add(5*time.Minute)) {
		t.Fatalf("unexpected alerts: %+v", got.alerts)
	}
	for _, alert := range got.alerts {
		if !alert.StartsAt.Equal(tick.Add(-time.Minute)) ||
			alert.Annotations["summary"] != "example" ||
			alert.GeneratorURL != "/graph?g0.expr=up+%3D%3D+0&g0.tab=1" {
			t.Fatalf("ownership changed the alert payload: %+v", alert)
		}
	}
	n.Close()
	select {
	case extra := <-requests:
		t.Fatalf("extra notification: %+v", extra)
	default:
	}
}

func TestSendFailsClosedWithoutOwnershipMetadata(t *testing.T) {
	n := Tenant{ownership: func(context.Context, rulelease.Token) (time.Time, error) {
		t.Fatal("looked up an unstamped alert")
		return time.Time{}, nil
	}}
	req := httptest.NewRequest(http.MethodPost, "/api/v2/alerts",
		strings.NewReader(`[{"labels":{"alertname":"probe"},"generatorURL":"/graph"}]`))
	if _, err := n.send(t.Context(), t.Context(), nil, req, "tenant"); !errors.Is(err, rulelease.ErrExpired) {
		t.Fatalf("send error = %v", err)
	}
}
