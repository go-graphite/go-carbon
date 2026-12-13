package amruntime

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/alertmanager/nflog"
	"github.com/prometheus/alertmanager/nflog/nflogpb"
	"github.com/prometheus/alertmanager/types"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/model"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertsapi"
)

var fixturePeerKey = []byte(strings.Repeat("secret", 6))

const (
	fastPeer = "127.0.0.1:19090"
	slowPeer = "127.0.0.1:19091"
	downPeer = "127.0.0.1:19092"
)

type peerRoundTrip func(*http.Request) (*http.Response, error)

func (f peerRoundTrip) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func enableTestPeers(t *testing.T, r *Runtime, worker peerRoundTrip, hosts ...string) {
	t.Helper()
	urls := make([]string, len(hosts))
	for i, host := range hosts {
		urls[i] = "http://" + host
	}
	rep, err := newReplication(PeerOptions{URLs: urls, Secret: fixturePeerKey})
	if err != nil {
		t.Fatal(err)
	}
	rep.client.Transport = worker
	r.replication = rep
	rep.start()
}

func peerReply(code int) *http.Response {
	return &http.Response{StatusCode: code, Body: http.NoBody}
}

func postPeer(t *testing.T, h http.Handler, update alertsapi.PeerUpdate, header, signature string, want int) {
	t.Helper()
	body, err := json.Marshal(update)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, alertsapi.PeerPath, bytes.NewReader(body))
	req.Header.Set(alertsapi.TenantHeader, header)
	if signature == "valid" {
		signature = alertsapi.SignPeerUpdate(fixturePeerKey, body)
	}
	req.Header.Set(alertsapi.PeerSignature, signature)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != want {
		t.Fatalf("%s tenant=%q generation=%d: got HTTP %d want %d", update.Kind, update.Tenant, update.Generation, rec.Code, want)
	}
}

func peerAlert(name string, now time.Time) *types.Alert {
	return &types.Alert{
		Alert:     model.Alert{Labels: model.LabelSet{"alertname": model.LabelValue(name)}, StartsAt: now, EndsAt: now.Add(time.Hour)},
		UpdatedAt: now,
	}
}

func TestPeerAuthenticationTenantAndGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, owner, standby, ownerClock, standbyClock := ownershipPair(t)
		standby.tenant("other")
		configure(t, store, "other", simpleConfig)
		enableTestPeers(t, standby, func(*http.Request) (*http.Response, error) {
			return peerReply(http.StatusNoContent), nil
		}, fastPeer)
		owner.reconcile(t.Context())
		current := owner.tenant(ownershipTenant).grant.record
		h := standby.PeerHandler()
		u := alertsapi.PeerUpdate{
			Tenant: ownershipTenant, Owner: current.Owner, Generation: current.Generation, Kind: alertsapi.PeerSnapshot,
			AlertVersion: 1, Alerts: []*types.Alert{peerAlert("pending", time.Now())},
		}
		postPeer(t, h, u, ownershipTenant, "", http.StatusUnauthorized)
		postPeer(t, h, u, ownershipTenant, strings.Repeat("00", 32), http.StatusUnauthorized)
		postPeer(t, standby.Handler(alertsapi.Limits{}), u, ownershipTenant, "valid", http.StatusNotFound)
		u.Tenant = "excluded"
		postPeer(t, h, u, ownershipTenant, "valid", http.StatusForbidden)
		u.Tenant = "other"
		postPeer(t, h, u, ownershipTenant, "valid", http.StatusConflict)
		u.Tenant = ownershipTenant
		u.Kind = alertsapi.PeerAlerts
		postPeer(t, h, u, ownershipTenant, "valid", http.StatusConflict)
		u.Kind = alertsapi.PeerSnapshot
		postPeer(t, h, u, "other", "valid", http.StatusNoContent)
		if got := standby.tenant(ownershipTenant).received.alertVersion; got != 1 || standby.tenant("other").current != nil {
			t.Fatalf("client tenant header changed peer routing, version=%d", got)
		}
		u.Kind = alertsapi.PeerAlerts
		u.AlertVersion = 3
		u.Alerts = []*types.Alert{peerAlert("unapplied", time.Now())}
		postPeer(t, h, u, ownershipTenant, "valid", http.StatusConflict)
		u.AlertVersion = 1
		postPeer(t, h, u, ownershipTenant, "valid", http.StatusNoContent)
		if _, err := standby.tenant(ownershipTenant).current.alerts.Get(u.Alerts[0].Fingerprint()); err == nil {
			t.Fatal("gap or repeated version changed the pending alert set")
		}
		u.Kind = alertsapi.PeerSnapshot
		u.AlertVersion = 3
		postPeer(t, h, u, ownershipTenant, "valid", http.StatusNoContent)
		if _, err := standby.tenant(ownershipTenant).current.alerts.Get(peerAlert("pending", time.Now()).Fingerprint()); err == nil {
			t.Fatal("authoritative snapshot retained a removed alert")
		}

		// Advance the shared record without polling the standby first.
		ownerClock.set(current.Expires.Add(owner.opts.Ownership.SkewMargin))
		standbyClock.set(ownerClock.now())
		if _, err := owner.claim(t.Context(), ownershipTenant); err != nil {
			t.Fatal(err)
		}
		u.Kind = alertsapi.PeerAlerts
		u.AlertVersion = 4
		postPeer(t, h, u, ownershipTenant, "valid", http.StatusConflict)
	})
}

func TestPeerFanoutRejoinAndTombstone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, owner, standby, _, _ := ownershipPair(t)
		enableTestPeers(t, standby, func(*http.Request) (*http.Response, error) {
			return peerReply(http.StatusNoContent), nil
		}, fastPeer)
		h := standby.PeerHandler()
		unblock := make(chan struct{})
		defer func() {
			close(unblock)
			if err := owner.Close(t.Context()); err != nil {
				t.Error(err)
			}
		}()
		slowStarted, downStarted := make(chan struct{}, 1), make(chan struct{}, 1)
		var failedDown atomic.Bool
		var appliedMu sync.Mutex
		var applied []alertsapi.PeerKind
		received := func() []alertsapi.PeerKind {
			appliedMu.Lock()
			defer appliedMu.Unlock()
			return slices.Clone(applied)
		}
		enableTestPeers(t, owner, func(req *http.Request) (*http.Response, error) {
			switch req.URL.Host {
			case slowPeer:
				select {
				case slowStarted <- struct{}{}:
				default:
				}
				select {
				case <-unblock:
					return peerReply(http.StatusNoContent), nil
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			case downPeer:
				if failedDown.CompareAndSwap(false, true) {
					downStarted <- struct{}{}
					return nil, errors.New("peer unavailable")
				}
				return peerReply(http.StatusNoContent), nil
			default:
				var update alertsapi.PeerUpdate
				body, err := req.GetBody()
				if err != nil {
					return nil, err
				}
				err = json.NewDecoder(body).Decode(&update)
				body.Close()
				if err != nil {
					return nil, err
				}
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if rec.Code == http.StatusNoContent {
					appliedMu.Lock()
					applied = append(applied, update.Kind)
					appliedMu.Unlock()
				}
				return rec.Result(), nil
			}
		}, fastPeer, slowPeer, downPeer)

		owner.reconcile(t.Context())
		synctest.Wait()
		<-slowStarted
		<-downStarted
		hOwner := owner.Handler(alertsapi.Limits{})
		hStandby := standby.Handler(alertsapi.Limits{})
		now := time.Now()
		post := func(name string) {
			expectHTTP(t, hOwner, ownershipTenant, http.MethodPost, apiPrefix+"/alerts",
				[]any{alertBody(now, name)}, http.StatusOK)
		}
		expectHTTP(t, hStandby, ownershipTenant, http.MethodPost, apiPrefix+"/alerts",
			[]any{alertBody(now, "blocked")}, http.StatusServiceUnavailable)
		for range peerQueueSize + 2 {
			post("firing")
			synctest.Wait()
		}
		fast, slow, down := owner.replication.peers[0], owner.replication.peers[1], owner.replication.peers[2]
		if len(slow.queue) != peerQueueSize || counter(t, slow.dropped) == 0 || counter(t, down.failed) == 0 || counter(t, fast.dropped) != 0 {
			t.Fatalf("fanout counters: slow queue=%d dropped=%v down failures=%v fast dropped=%v",
				len(slow.queue), counter(t, slow.dropped), counter(t, down.failed), counter(t, fast.dropped))
		}
		if got := expectHTTP(t, hStandby, ownershipTenant, http.MethodGet, apiPrefix+"/alerts", nil, http.StatusOK); !strings.Contains(got, "firing") {
			t.Fatalf("healthy standby lost alerts while other peers failed: %s", got)
		}

		result := expectHTTP(t, hOwner, ownershipTenant, http.MethodPost, apiPrefix+"/silences", silenceBody(now, "firing"), http.StatusOK)
		var added struct {
			ID string `json:"silenceID"`
		}
		if err := json.Unmarshal([]byte(result), &added); err != nil || added.ID == "" {
			t.Fatalf("create silence: %q, %v", result, err)
		}
		synctest.Wait()
		body, err := owner.tenant(ownershipTenant).current.replica.snapshot(t.Context())
		var preDelete alertsapi.PeerUpdate
		if err != nil || json.Unmarshal(body, &preDelete) != nil {
			t.Fatalf("snapshot before silence deletion: %v", err)
		}
		path := apiPrefix + "/silence/" + added.ID
		<-time.After(time.Millisecond)
		expectHTTP(t, hOwner, ownershipTenant, http.MethodDelete, path, nil, http.StatusOK)
		synctest.Wait()
		assertExpired := func() {
			t.Helper()
			got := expectHTTP(t, hStandby, ownershipTenant, http.MethodGet, path, nil, http.StatusOK)
			if !strings.Contains(got, `"state":"expired"`) {
				t.Fatalf("silence tombstone missing: %s", got)
			}
		}
		assertExpired()
		postPeer(t, h, preDelete, "", "valid", http.StatusNoContent)
		assertExpired()

		// Model a peer restart and its next quiet health probe.
		slot := standby.tenant(ownershipTenant)
		slot.mu.Lock()
		slot.clearStandby()
		slot.mu.Unlock()
		prior := len(received())
		<-time.After(peerProbeEvery)
		synctest.Wait()
		got := received()
		if len(got) <= prior || got[prior] != alertsapi.PeerSnapshot {
			t.Fatalf("rejoin did not start with a full transfer: %v", got[prior:])
		}
		post("after-rejoin")
		synctest.Wait()
		got = received()
		if got[len(got)-1] != alertsapi.PeerAlerts {
			t.Fatalf("rejoined peer did not resume deltas: %v", got[prior:])
		}
		assertExpired()
		if got := expectHTTP(t, hStandby, ownershipTenant, http.MethodGet, apiPrefix+"/alerts", nil, http.StatusOK); !strings.Contains(got, "firing") || !strings.Contains(got, "after-rejoin") {
			t.Fatalf("rejoin lost full or delta alerts: %s", got)
		}
	})
}

func counter(t *testing.T, c interface{ Write(*dto.Metric) error }) float64 {
	t.Helper()
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetCounter().GetValue()
}

func TestPeerPromotionRetainsLiveState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, owner, standby, ownerClock, standbyClock := ownershipPair(t)
		for _, r := range []*Runtime{owner, standby} {
			target := standby
			if r == standby {
				target = owner
			}
			enableTestPeers(t, r, func(req *http.Request) (*http.Response, error) {
				rec := httptest.NewRecorder()
				target.PeerHandler().ServeHTTP(rec, req)
				return rec.Result(), nil
			}, fastPeer)
		}
		owner.reconcile(t.Context())
		slot := owner.tenant(ownershipTenant)
		now := time.Now()
		h := owner.Handler(alertsapi.Limits{})
		expectHTTP(t, h, ownershipTenant, http.MethodPost, apiPrefix+"/alerts", []any{alertBody(now, "Pending")}, http.StatusOK)
		// Interrupt between the stock silence mutation and its checkpoint.
		body := expectHTTP(t, slot.current.handler, ownershipTenant, http.MethodPost, apiPrefix+"/silences",
			silenceBody(now, "Pending"), http.StatusOK)
		var added struct {
			ID string `json:"silenceID"`
		}
		if err := json.Unmarshal([]byte(body), &added); err != nil || added.ID == "" {
			t.Fatalf("create silence: %q, %v", body, err)
		}
		receiver := &nflogpb.Receiver{GroupName: "main", Integration: "webhook"}
		if err := slot.current.state.NotificationLog.Log(receiver, "sent", []uint64{1}, nil, nil, time.Hour); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, tag, err := store.GetCheckpointVersion(t.Context(), ownershipTenant); err != nil || tag != slot.checkpointTag {
			t.Fatalf("unexpected checkpoint: %q, %v", tag, err)
		}
		old := standby.tenant(ownershipTenant).current
		expiry := slot.grant.record.Expires
		ownerClock.set(expiry)
		standbyClock.set(expiry.Add(standby.opts.Ownership.SkewMargin))
		standby.reconcile(t.Context())
		assertRole(t, standby, true)
		if standby.tenant(ownershipTenant).current != old {
			t.Fatal("promotion replaced the live standby runtime")
		}
		h = standby.Handler(alertsapi.Limits{})
		expectHTTP(t, h, ownershipTenant, http.MethodGet, apiPrefix+"/silence/"+added.ID, nil, http.StatusOK)
		if got := expectHTTP(t, h, ownershipTenant, http.MethodGet, apiPrefix+"/alerts", nil, http.StatusOK); !strings.Contains(got, "Pending") {
			t.Fatalf("promotion lost a pending alert: %s", got)
		}
		if entries, err := old.state.NotificationLog.Query(nflog.QReceiver(receiver), nflog.QGroupKey("sent")); err != nil || len(entries) != 1 {
			t.Fatalf("promotion lost the peer notification log: %v, %v", entries, err)
		}
		// The other process still represents the killed owner in this bubble.
		// Move it to standby so the promoted owner's final drain has a target.
		_ = reconcileOwnership(t, owner)
		if err := standby.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestPeerDrainBeforeRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, owner, standby, _, _ := ownershipPair(t)
		enableTestPeers(t, standby, func(*http.Request) (*http.Response, error) {
			return peerReply(http.StatusNoContent), nil
		}, fastPeer)
		hStandby := standby.PeerHandler()
		var draining, flushed atomic.Bool
		enableTestPeers(t, owner, func(req *http.Request) (*http.Response, error) {
			if draining.Load() {
				body, err := io.ReadAll(req.Body)
				if err != nil {
					return nil, err
				}
				req.Body = io.NopCloser(bytes.NewReader(body))
				var u alertsapi.PeerUpdate
				if err := json.Unmarshal(body, &u); err != nil {
					return nil, err
				}
				grant, err := standby.readGrant(req.Context(), ownershipTenant)
				if err != nil || u.Owner != grant.record.Owner {
					return nil, errors.New("ownership released before peer drain")
				}
				if u.Kind == alertsapi.PeerSnapshot && len(u.Alerts) == 1 {
					flushed.Store(true)
				}
			}
			rec := httptest.NewRecorder()
			hStandby.ServeHTTP(rec, req)
			return rec.Result(), nil
		}, fastPeer)
		owner.reconcile(t.Context())
		h := owner.Handler(alertsapi.Limits{})
		expectHTTP(t, h, ownershipTenant, http.MethodPost, apiPrefix+"/alerts", []any{alertBody(time.Now(), "Drain")}, http.StatusOK)
		synctest.Wait()
		draining.Store(true)
		if err := owner.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		record, err := standby.readGrant(t.Context(), ownershipTenant)
		if err != nil || !flushed.Load() || record.record.Owner != "" {
			t.Fatalf("flushed=%v release=%+v err=%v", flushed.Load(), record.record, err)
		}
	})
}

func TestPeerRetirementClearsStandbyState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, owner, standby, _, _ := ownershipPair(t)
		enableTestPeers(t, standby, func(*http.Request) (*http.Response, error) {
			return peerReply(http.StatusNoContent), nil
		}, fastPeer)
		peer := standby.PeerHandler()
		enableTestPeers(t, owner, func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			peer.ServeHTTP(rec, req)
			return rec.Result(), nil
		}, fastPeer)
		defer func() {
			if err := owner.Close(t.Context()); err != nil {
				t.Error(err)
			}
		}()
		owner.reconcile(t.Context())
		h := owner.Handler(alertsapi.Limits{})
		now := time.Now()
		expectHTTP(t, h, ownershipTenant, http.MethodPost, apiPrefix+"/alerts", []any{alertBody(now, "old")}, http.StatusOK)
		expectHTTP(t, h, ownershipTenant, http.MethodPost, apiPrefix+"/silences", silenceBody(now, "old"), http.StatusOK)
		synctest.Wait()
		slot := standby.tenant(ownershipTenant)
		if slot.received.generation != 1 {
			t.Fatalf("standby did not receive generation 1: %+v", slot.received)
		}
		// The standby never polls while the tenant config is absent.
		expectHTTP(t, h, ownershipTenant, http.MethodDelete, alertsapi.ConfigPath, nil, http.StatusOK)
		expectHTTP(t, h, ownershipTenant, http.MethodPost, alertsapi.ConfigPath,
			map[string]string{"alertmanager_config": simpleConfig}, http.StatusCreated)
		expectHTTP(t, h, ownershipTenant, http.MethodPost, apiPrefix+"/alerts", []any{alertBody(now, "new")}, http.StatusOK)
		synctest.Wait()
		if slot.received.generation != 2 || slot.retiredGeneration != 1 {
			t.Fatalf("did not observe retired state at re-creation: %+v retired=%d", slot.received, slot.retiredGeneration)
		}
		h = standby.Handler(alertsapi.Limits{})
		assertAlerts := expectHTTP(t, h, ownershipTenant, http.MethodGet, apiPrefix+"/alerts", nil, http.StatusOK)
		if strings.Contains(assertAlerts, `"old"`) || !strings.Contains(assertAlerts, `"new"`) {
			t.Fatalf("retirement retained stale alerts: %s", assertAlerts)
		}
		if silences := expectHTTP(t, h, ownershipTenant, http.MethodGet, apiPrefix+"/silences", nil, http.StatusOK); strings.TrimSpace(silences) != "[]" {
			t.Fatalf("retirement retained stale silences: %s", silences)
		}
	})
}
