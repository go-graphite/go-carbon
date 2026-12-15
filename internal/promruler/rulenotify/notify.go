// Package rulenotify connects a rule owner to its configured Alertmanager.
package rulenotify

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/notifier"
	"github.com/prometheus/prometheus/rules"

	"github.com/go-graphite/go-carbon/internal/promruler/rulelease"
	"github.com/go-graphite/go-carbon/internal/promruler/rulesapi"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

// Tenant owns discovery, delivery queues and a metrics registry for one owner.
type Tenant struct {
	external *url.URL
	manager  *notifier.Manager
	metrics  *prometheus.Registry
	cancel   context.CancelFunc
	wg       sync.WaitGroup

	ownership func(context.Context, rulelease.Token) (time.Time, error)
	delivery  *deliveryCounters
	timeout   time.Duration
	stopIO    context.CancelFunc
	closeOnce sync.Once
	mu        sync.Mutex
	closed    bool
	active    sync.WaitGroup
}

func NewTenant(owner string, cfg Config, logger *slog.Logger, ownership *rulelease.S3) (*Tenant, error) {
	if err := rulestore.ValidateTenant(owner); err != nil {
		return nil, err
	}
	external, prom, targets, err := cfg.prepare()
	if err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.Default()
	}
	n := &Tenant{external: external, metrics: prometheus.NewRegistry(), timeout: cfg.Timeout}
	if ownership != nil {
		n.ownership = ownership.NotificationDeadline
		n.delivery = &deliveryCounters{byTarget: make(map[string]deliveryCount)}
	}
	sendCtx, stopIO := context.WithCancel(context.Background())
	n.stopIO = stopIO
	n.manager = notifier.NewManager(&notifier.Options{
		QueueCapacity: cfg.QueueCapacity, MaxBatchSize: cfg.MaxBatchSize,
		DrainOnShutdown: true, Registerer: n.metrics,
		Do: func(ctx context.Context, client *http.Client, req *http.Request) (*http.Response, error) {
			return n.send(sendCtx, ctx, client, req, owner)
		},
	}, model.UTF8Validation, logger)
	if err := n.manager.ApplyConfig(prom); err != nil {
		stopIO()
		return nil, err
	}

	updates := make(chan targetUpdate)
	n.wg.Go(func() { n.manager.Run(updates) })
	initial := staticTargets(targets)
	if len(initial) != 0 {
		updates <- initial
		// Run receives the next update only after installing the static
		// destinations. The empty snapshot has no effect on existing sets.
		updates <- nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	n.cancel = cancel
	if len(initial) != len(targets) {
		n.wg.Go(func() {
			ticker := time.NewTicker(cfg.RefreshInterval)
			defer ticker.Stop()
			for {
				update := dnsTargets(ctx, targets, net.DefaultResolver, cfg.Timeout, logger)
				select {
				case updates <- update:
				case <-ctx.Done():
					return
				}
				if n.delivery != nil {
					// Wait for the notifier to finish applying the snapshot
					// before forgetting counters for removed destinations.
					select {
					case updates <- nil:
						n.delivery.retain(n.manager.Alertmanagers())
					case <-ctx.Done():
						return
					}
				}
				select {
				case <-ticker.C:
				case <-ctx.Done():
					return
				}
			}
		})
	}
	return n, nil
}

func (n *Tenant) send(lifetime, ctx context.Context, client *http.Client, req *http.Request, owner string) (*http.Response, error) {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return nil, context.Canceled
	}
	n.active.Add(1)
	n.mu.Unlock()
	defer n.active.Done()

	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(lifetime, cancel)
	defer func() {
		stop()
		cancel()
	}()
	if err := lifetime.Err(); err != nil {
		return nil, err
	}
	var posted int
	if n.ownership != nil {
		count, deadline, err := n.filterOwned(ctx, req)
		if err != nil {
			return nil, err
		}
		posted = count
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	req.Header.Set(rulesapi.TenantHeader, owner)
	resp, err := client.Do(req.WithContext(ctx))
	if posted != 0 {
		n.delivery.record(req.URL.String(), posted, err != nil || resp.StatusCode/100 != 2)
	}
	if err != nil {
		return nil, err
	}
	// The notifier only checks the status and discards the body. Drain it
	// before releasing the shutdown budget and the request context.
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	resp.Body = http.NoBody
	return resp, nil
}

func (n *Tenant) ExternalURL() *url.URL { return n.external }

func (n *Tenant) MetricsHandler() http.Handler {
	return promhttp.HandlerFor(prometheus.GathererFunc(n.gather), promhttp.HandlerOpts{})
}

// Notify leaves resend scheduling, timestamps and labels with the rule engine.
func (n *Tenant) Notify() rules.NotifyFunc {
	forward := rules.SendAlerts(n.manager, n.external.String())
	return func(ctx context.Context, expr string, alerts ...*rules.Alert) {
		if len(alerts) == 0 {
			return
		}
		for _, alert := range alerts {
			if alert.ResolvedAt.IsZero() {
				// The callback receives copies. Mimir advertises five
				// intervals of validity where upstream advertises four.
				alert.ValidUntil = alert.ValidUntil.Add(alert.ValidUntil.Sub(alert.LastSentAt) / 4)
			}
		}
		if n.ownership != nil {
			if pending, ok := ctx.Value(pendingKey{}).(*Pending); ok {
				rules.SendAlerts(pending, n.external.String())(ctx, expr, alerts...)
			}
			return
		}
		forward(ctx, expr, alerts...)
	}
}

// Close stops discovery and gives pending delivery one notification timeout
// to drain. The evaluator stops its workers before calling Close.
func (n *Tenant) Close() {
	n.closeOnce.Do(func() {
		n.cancel()
		deadline := time.AfterFunc(n.timeout, n.stopIO)
		defer deadline.Stop()
		n.manager.Stop()
		n.wg.Wait()

		n.mu.Lock()
		n.closed = true
		n.mu.Unlock()
		n.active.Wait()
		n.stopIO()
	})
}
