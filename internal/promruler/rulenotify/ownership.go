package rulenotify

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/alertmanager/api/v2/models"
	"github.com/prometheus/prometheus/notifier"

	"github.com/go-graphite/go-carbon/internal/promruler/rulelease"
)

type pendingKey struct{}

// Pending holds the notifications from a single evaluation until the tick
// has committed its claim. The upstream rule engine still selects the alerts.
type Pending struct {
	alerts []*notifier.Alert
}

func (p *Pending) Context(ctx context.Context) context.Context {
	return context.WithValue(ctx, pendingKey{}, p)
}

func (p *Pending) Send(alerts ...*notifier.Alert) {
	p.alerts = append(p.alerts, alerts...)
}

func (n *Tenant) EnqueueOwned(ctx context.Context, token rulelease.Token, pending Pending) error {
	if len(pending.alerts) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, n.timeout)
	defer cancel()
	if _, err := n.ownership(ctx, token); err != nil {
		return err
	}
	encoded, err := json.Marshal(token)
	if err != nil {
		return err
	}
	// The upstream queue has no per-alert context and can mix groups in
	// a batch. Carry the token in an internal URL fragment. It survives
	// queueing and relabeling and is removed before every HTTP send.
	suffix := "#" + base64.RawURLEncoding.EncodeToString(encoded)
	for _, alert := range pending.alerts {
		alert.GeneratorURL += suffix
	}
	n.manager.Send(pending.alerts...)
	return nil
}

func (n *Tenant) filterOwned(ctx context.Context, req *http.Request) (int, time.Time, error) {
	var batch models.PostableAlerts
	err := json.NewDecoder(req.Body).Decode(&batch)
	_ = req.Body.Close()
	if err != nil {
		return 0, time.Time{}, err
	}

	// Resolve each epoch once per destination batch. A stale or unreachable
	// group must never take a different group's alerts out of the batch.
	checked := make(map[string]time.Time)
	var checkErr error
	for _, alert := range batch {
		if alert == nil {
			continue
		}
		_, marker, ok := strings.Cut(string(alert.GeneratorURL), "#")
		if !ok {
			continue
		}
		if _, ok := checked[marker]; ok {
			continue
		}
		expires, err := n.checkMarker(ctx, marker)
		checked[marker] = expires
		checkErr = errors.Join(checkErr, err)
	}

	// A check for another group may have used up the remaining lease time.
	// Keep independently valid groups and bound the POST by their earliest
	// deadline.
	now := time.Now()
	kept := batch[:0]
	var deadline time.Time
	for _, alert := range batch {
		if alert == nil {
			continue
		}
		link, marker, ok := strings.Cut(string(alert.GeneratorURL), "#")
		expires := checked[marker]
		if !ok || !now.Before(expires) {
			continue
		}
		alert.GeneratorURL = alert.GeneratorURL[:len(link)]
		kept = append(kept, alert)
		if deadline.IsZero() || expires.Before(deadline) {
			deadline = expires
		}
	}
	if len(kept) == 0 {
		return 0, time.Time{}, errors.Join(rulelease.ErrExpired, checkErr)
	}
	body, err := json.Marshal(kept)
	if err != nil {
		return 0, time.Time{}, err
	}
	req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(body)), nil }
	req.Body, _ = req.GetBody()
	req.ContentLength = int64(len(body))
	return len(kept), deadline, nil
}

func (n *Tenant) checkMarker(ctx context.Context, marker string) (time.Time, error) {
	var token rulelease.Token
	if raw, err := base64.RawURLEncoding.DecodeString(marker); err != nil || json.Unmarshal(raw, &token) != nil {
		return time.Time{}, rulelease.ErrExpired
	}
	expires, err := n.ownership(ctx, token)
	if err != nil {
		return time.Time{}, err
	}
	return expires, nil
}
