package amruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/alertmanager/provider/mem"
	"github.com/prometheus/alertmanager/types"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertsapi"
)

const (
	maxPeers         = 8
	peerQueueSize    = 64
	maxPeerDelta     = 256 << 10
	peerRequestLimit = time.Second
	peerProbeEvery   = time.Second
	peerDrainLimit   = 2 * time.Second
)

type PeerOptions struct {
	URLs   []string
	Secret []byte
}

type replication struct {
	secret  []byte
	client  *http.Client
	metrics *prometheus.Registry
	sources sync.Map // tenant ID -> *replicaSource; only current owners
	peers   []*replicationPeer
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	closing atomic.Bool
}

type replicationPeer struct {
	url         string
	queue       chan replicaEvent
	dropped     prometheus.Counter
	failed      prometheus.Counter
	resync      atomic.Bool
	operatorAck *atomic.Int64
}

type replicaEvent struct {
	source *replicaSource
	body   []byte
}

type replicaSource struct {
	replication *replication
	tenant      *tenantRuntime
	identity    alertsapi.PeerUpdate
	active      atomic.Bool

	// Serialize alert admission with taking the provider's snapshot view.
	// Network I/O and snapshot encoding happen after the lock is released.
	alertMu      sync.Mutex
	alertVersion uint64
}

// Use the original provider and replicate only alerts admitted by the stock
// API. This includes the valid subset when a partially invalid batch returns
// a 400. Each replica sees the owner's timestamps and timeout decisions.
type replicatedProvider struct {
	*mem.Alerts
	source atomic.Pointer[replicaSource]
}

func (p *replicatedProvider) Put(ctx context.Context, alerts ...*types.Alert) error {
	source := p.source.Load()
	if source == nil || len(alerts) == 0 {
		return p.Alerts.Put(ctx, alerts...)
	}
	source.alertMu.Lock()
	defer source.alertMu.Unlock()
	if err := p.Alerts.Put(ctx, alerts...); err != nil {
		return err
	}
	source.alertVersion++
	update := source.update(alertsapi.PeerAlerts)
	update.AlertVersion = source.alertVersion
	update.Alerts = alerts
	source.offer(update)
	return nil
}

func peerEndpoint(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" ||
		u.ForceQuery || u.Fragment != "" || u.RawPath != "" || (u.Path != "" && u.Path != "/") {
		return "", errors.New("peer URL must be an HTTP(S) origin without credentials")
	}
	if u.Scheme != "https" {
		address, err := netip.ParseAddrPort(u.Host)
		if u.Scheme != "http" || err != nil || !address.Addr().IsLoopback() || address.Port() == 0 {
			return "", errors.New("peer URL requires HTTPS or an HTTP loopback IP and port")
		}
	}
	u.Path = alertsapi.PeerPath
	return u.String(), nil
}

func newReplication(opts PeerOptions) (*replication, error) {
	if len(opts.URLs) == 0 || len(opts.URLs) > maxPeers || len(opts.Secret) < alertsapi.MinPeerSecretSize {
		return nil, fmt.Errorf("peer replication requires 1–%d URLs and a secret of at least %d bytes", maxPeers, alertsapi.MinPeerSecretSize)
	}
	reg := prometheus.NewRegistry()
	dropped := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "promalertmanager_peer_dropped_updates_total",
		Help: "Updates dropped for a peer, including queue overflow and oversized deltas.",
	}, []string{"peer"})
	failed := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "promalertmanager_peer_failed_transfers_total",
		Help: "Peer requests or snapshot preparation attempts that failed.",
	}, []string{"peer"})
	reg.MustRegister(dropped, failed)
	transport := &http.Transport{
		DialContext:            (&net.Dialer{Timeout: peerRequestLimit, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:      true,
		MaxIdleConns:           2 * maxPeers,
		MaxIdleConnsPerHost:    2,
		MaxConnsPerHost:        2,
		IdleConnTimeout:        time.Minute,
		MaxResponseHeaderBytes: 16 << 10,
	}
	client := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	rep := &replication{secret: slices.Clone(opts.Secret), client: client, metrics: reg}
	seen := make(map[string]bool, len(opts.URLs))
	for _, raw := range opts.URLs {
		endpoint, err := peerEndpoint(raw)
		if err != nil {
			return nil, err
		}
		if seen[endpoint] {
			return nil, errors.New("duplicate peer URL")
		}
		seen[endpoint] = true
		rep.peers = append(rep.peers, &replicationPeer{
			url: endpoint, queue: make(chan replicaEvent, peerQueueSize),
			dropped: dropped.WithLabelValues(raw), failed: failed.WithLabelValues(raw),
		})
	}
	return rep, nil
}

func (r *Runtime) PeerHandler() http.Handler {
	if r.replication == nil {
		return http.NotFoundHandler()
	}
	mux := http.NewServeMux()
	mux.Handle(alertsapi.PeerPath, alertsapi.PeerHandler(r.replication.secret, r.receivePeerUpdate))
	mux.Handle("/metrics", promhttp.HandlerFor(r.replication.metrics, promhttp.HandlerOpts{}))
	return mux
}

func (r *replication) start() {
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	for _, peer := range r.peers {
		r.wg.Go(func() { r.runPeer(ctx, peer) })
	}
}

func (r *replication) close() {
	r.cancel()
	r.wg.Wait()
	r.client.CloseIdleConnections()
}

func (r *replication) source(id string, t *tenantRuntime, owner ownershipRecord) *replicaSource {
	source := &replicaSource{
		replication: r, tenant: t,
		identity: alertsapi.PeerUpdate{Tenant: id, Owner: owner.Owner, Generation: owner.Generation},
	}
	source.active.Store(true)
	t.peerAlerts.source.Store(source)
	t.state.Silences.SetBroadcast(func(data []byte) {
		update := source.update(alertsapi.PeerSilence)
		update.Silences = data
		source.offer(update)
	})
	t.state.NotificationLog.SetBroadcast(func(data []byte) {
		update := source.update(alertsapi.PeerNFLog)
		update.NFLog = data
		source.offer(update)
	})
	return source
}

func (s *replicaSource) update(kind alertsapi.PeerKind) alertsapi.PeerUpdate {
	update := s.identity
	update.Kind = kind
	return update
}

func (s *replicaSource) register() {
	s.replication.sources.Store(s.identity.Tenant, s)
	s.offer(s.update(alertsapi.PeerProbe))
}

func (s *replicaSource) stop() {
	s.active.Store(false)
	s.replication.sources.CompareAndDelete(s.identity.Tenant, s)
	s.tenant.peerAlerts.source.Store(nil)
	s.tenant.state.Silences.SetBroadcast(func([]byte) {})
	s.tenant.state.NotificationLog.SetBroadcast(func([]byte) {})
}

func (s *replicaSource) offer(update alertsapi.PeerUpdate) {
	if !s.active.Load() {
		return
	}
	body, err := encodePeerUpdate(update, maxPeerDelta)
	for _, peer := range s.replication.peers {
		if err == nil {
			select {
			case peer.queue <- replicaEvent{source: s, body: body}:
				continue
			default:
			}
		}
		peer.dropped.Inc()
		peer.resync.Store(true)
	}
}

// Keep JSON encoding bounded even for a single very large alert. Strings can
// expand by six in JSON and binary state by four thirds in base64.
func alertWireBudget(a *types.Alert) int {
	n := 256 + 6*len(a.GeneratorURL)
	for k, v := range a.Labels {
		n += 6 * (1 + len(k) + len(v))
	}
	for k, v := range a.Annotations {
		n += 6 * (1 + len(k) + len(v))
	}
	return n
}

var errPeerBodyTooLarge = errors.New("peer update exceeds the body limit")

func encodePeerUpdate(update alertsapi.PeerUpdate, limit int) ([]byte, error) {
	budget := limit - 512 - len(update.Silences)*2 - len(update.NFLog)*2
	for _, alert := range update.Alerts {
		budget -= alertWireBudget(alert)
		if budget < 0 {
			return nil, errPeerBodyTooLarge
		}
	}
	if budget < 0 {
		return nil, errPeerBodyTooLarge
	}
	body, err := json.Marshal(update)
	if len(body) > limit {
		return nil, errPeerBodyTooLarge
	}
	return body, err
}

func (s *replicaSource) snapshot(ctx context.Context) ([]byte, error) {
	update := s.update(alertsapi.PeerSnapshot)
	s.alertMu.Lock()
	update.AlertVersion = s.alertVersion
	alerts := s.tenant.alerts.GetPending()
	s.alertMu.Unlock()
	defer alerts.Close()
	budget := alertsapi.MaxPeerBodyBytes
	for alert := range alerts.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		budget -= alertWireBudget(alert.Data)
		if budget < 0 {
			return nil, errPeerBodyTooLarge
		}
		update.Alerts = append(update.Alerts, alert.Data)
	}
	if err := alerts.Err(); err != nil {
		return nil, err
	}
	var err error
	update.Silences, err = s.tenant.state.Silences.MarshalBinary()
	if err != nil {
		return nil, err
	}
	update.NFLog, err = s.tenant.state.NotificationLog.MarshalBinary()
	if err != nil {
		return nil, err
	}
	return encodePeerUpdate(update, alertsapi.MaxPeerBodyBytes)
}

func (r *replication) send(ctx context.Context, peer *replicationPeer, body []byte) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, peerRequestLimit)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, peer.url, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(alertsapi.PeerSignature, alertsapi.SignPeerUpdate(r.secret, body))
	resp, err := r.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if peer.operatorAck != nil && resp.StatusCode == http.StatusNoContent {
		peer.operatorAck.Store(time.Now().UnixNano())
	}
	return resp.StatusCode, nil
}

func (r *replication) transfer(ctx context.Context, peer *replicationPeer, source *replicaSource) (int, error) {
	body, err := source.snapshot(ctx)
	if err != nil {
		peer.failed.Inc()
		return 0, err
	}
	code, err := r.send(ctx, peer, body)
	if err != nil || code != http.StatusNoContent {
		peer.failed.Inc()
	}
	return code, err
}

func (r *replication) runPeer(ctx context.Context, peer *replicationPeer) {
	tick := time.NewTicker(peerProbeEvery)
	defer tick.Stop()
	synced := make(map[*replicaSource]bool)
	paused := false
	update := func(source *replicaSource, body []byte) {
		if !source.active.Load() {
			return
		}
		status := http.StatusConflict
		var err error
		if synced[source] {
			status, err = r.send(ctx, peer, body)
		}
		if err == nil && status == http.StatusConflict {
			// A snapshot includes the current effect of this update. Any
			// concurrent or queued newer updates follow it on this worker.
			status, err = r.transfer(ctx, peer, source)
		} else if err != nil || status != http.StatusNoContent {
			peer.failed.Inc()
		}
		if ok := err == nil && status == http.StatusNoContent; ok {
			synced[source] = true
		} else {
			delete(synced, source)
			paused = err != nil && !errors.Is(err, errPeerBodyTooLarge)
		}
	}
	for ctx.Err() == nil {
		if peer.resync.Swap(false) {
			clear(synced)
		}
		select {
		case <-ctx.Done():
		case event := <-peer.queue:
			if paused {
				peer.dropped.Inc()
				continue
			}
			update(event.source, event.body)
		case <-tick.C:
			paused = false
			for source := range synced {
				if !source.active.Load() {
					delete(synced, source)
				}
			}
			r.sources.Range(func(_, value any) bool {
				source := value.(*replicaSource)
				probe, _ := encodePeerUpdate(source.update(alertsapi.PeerProbe), maxPeerDelta)
				update(source, probe)
				return !paused && ctx.Err() == nil
			})
		}
	}
}

// The dispatcher and client requests have stopped. A final full transfer
// supersedes queued updates and runs in parallel across peers, before release.
func (s *replicaSource) drain(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, peerDrainLimit)
	defer cancel()
	body, err := s.snapshot(ctx)
	if err != nil {
		return err
	}
	failures := make([]error, len(s.replication.peers))
	var wg sync.WaitGroup
	for i, peer := range s.replication.peers {
		wg.Go(func() {
			status, err := s.replication.send(ctx, peer, body)
			if err == nil && status != http.StatusNoContent {
				err = fmt.Errorf("peer returned HTTP %d", status)
			}
			if err != nil {
				peer.failed.Inc()
				failures[i] = fmt.Errorf("drain %s: %w", peer.url, err)
			}
		})
	}
	wg.Wait()
	return errors.Join(failures...)
}
