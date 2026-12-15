package ruler

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/prometheus/rules"

	"github.com/go-graphite/go-carbon/internal/promruler/rulelease"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

type ownershipMetrics struct {
	registry *prometheus.Registry
	groups   prometheus.Gauge
	changes  *prometheus.CounterVec
	slots    *prometheus.CounterVec
}

func newOwnershipMetrics() *ownershipMetrics {
	const prefix = "promruler_ownership_"
	m := &ownershipMetrics{
		registry: prometheus.NewRegistry(),
		groups: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: prefix + "groups",
			Help: "Configured rule groups assigned to this evaluator.",
		}),
		changes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: prefix + "group_changes_total",
			Help: "Local ownership and configuration transitions.",
		}, []string{"reason"}),
		slots: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: prefix + "skipped_ticks_total",
			Help: "Skipped rule evaluation slots, including rejected duplicate claims.",
		}, []string{"reason"}),
	}
	for _, reason := range []string{"acquired", "reloaded", "deleted", "reassigned", "lost", "shutdown"} {
		m.changes.WithLabelValues(reason)
	}
	for _, reason := range []string{"elapsed", "duplicate", "expired", "error"} {
		m.slots.WithLabelValues(reason)
	}
	m.registry.MustRegister(m.groups, m.changes, m.slots)
	return m
}

func (m *ownershipMetrics) handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// place filters a successfully loaded snapshot. The returned reasons preserve
// the distinction between an absent rule and a configured rule we cannot run.
func (e *Evaluator) place(ctx context.Context, next map[string]*worker) (map[string]string, error) {
	store := e.opts.Ownership
	var roster rulelease.Roster
	var err error
	if e.opts.OwnerRoutingURL != "" {
		roster, err = e.s3Ownership.HeartbeatRuntime(ctx, e.opts.OwnerRoutingURL)
	} else {
		roster, err = store.Heartbeat(ctx)
	}
	if err != nil {
		return nil, err
	}
	relinquish := make(map[string]string)
	for key, cur := range next {
		object, err := e.ownershipKey(cur).ObjectKey()
		if err != nil {
			return nil, err
		}
		if !roster.Prefers(object) {
			delete(next, key)
			relinquish[key] = "reassigned"
			continue
		}
		var token rulelease.Token
		if e.s3Ownership != nil {
			token, err = e.s3Ownership.AcquireActivated(ctx, object, cur.slot(e.now()), e.activateRulerWrite)
		} else {
			token, err = store.Acquire(ctx, object)
		}
		if err == nil {
			cur.lease = token
			continue
		}
		if prev := e.groups[key]; errors.Is(err, rulelease.ErrBusy) && prev != nil {
			// The prior worker may be inside the tick transaction; it
			// checks the epoch again at its next tick.
			cur.lease = prev.lease
			continue
		}
		delete(next, key)
		if errors.Is(err, rulelease.ErrHeld) {
			relinquish[key] = "reassigned"
		} else {
			relinquish[key] = "lost"
			if !errors.Is(err, rulelease.ErrBusy) {
				e.opts.Logger.Warn("acquire rule ownership", "group", object, "err", err)
			}
		}
	}
	for key, prev := range e.groups {
		if next[key] != nil || relinquish[key] != "" {
			continue
		}
		if err := store.Renew(ctx, prev.lease); err != nil && !errors.Is(err, rulelease.ErrBusy) {
			relinquish[key] = "deleted"
			e.opts.Logger.Warn("renew deleted group ownership", "group", prev.lease.Key, "err", err)
		}
	}
	return relinquish, nil
}

func (e *Evaluator) finishPlacement(next map[string]*worker, relinquish map[string]string) {
	// Workers that will lose the claim have already drained. Use a fresh
	// context because the config-load deadline may have expired while draining.
	ctx, cancel := context.WithTimeout(context.Background(), e.opts.Timeout)
	defer cancel()
	for key, prev := range e.groups {
		cur := next[key]
		switch {
		case cur == nil || cur.lease != prev.lease:
			reason := relinquish[key]
			if reason == "" && !prev.retired {
				reason = "lost"
			}
			if reason != "" && !prev.retired {
				e.ownership.changes.WithLabelValues(reason).Inc()
			}
			e.release(ctx, prev.lease)
		case !prev.retired && cur.retired:
			e.ownership.changes.WithLabelValues("deleted").Inc()
		case cur != prev && !cur.retired && !prev.retired:
			e.ownership.changes.WithLabelValues("reloaded").Inc()
		}
	}
	active := 0
	for key, cur := range next {
		if !cur.retired {
			active++
			if prev := e.groups[key]; prev == nil || cur.lease != prev.lease || prev.retired {
				e.ownership.changes.WithLabelValues("acquired").Inc()
			}
		}
	}
	e.ownership.groups.Set(float64(active))
}

func (e *Evaluator) leave() {
	ctx, cancel := context.WithTimeout(context.Background(), e.opts.Timeout)
	defer cancel()
	if err := e.opts.Ownership.Leave(ctx); err != nil {
		e.opts.Logger.Warn("leave rule ownership roster", "err", err)
	}
	for _, prev := range e.groups {
		e.release(ctx, prev.lease)
		if !prev.retired {
			e.ownership.changes.WithLabelValues("shutdown").Inc()
		}
	}
	e.ownership.groups.Set(0)
}

func (e *Evaluator) release(ctx context.Context, token rulelease.Token) {
	if err := e.opts.Ownership.Release(ctx, token); err != nil && !errors.Is(err, rulelease.ErrExpired) {
		e.opts.Logger.Warn("release rule ownership", "group", token.Key, "err", err)
	}
}

func (e *Evaluator) ownershipKey(w *worker) rulestore.Key {
	return rulestore.Key{Tenant: e.opts.Tenant, Namespace: w.namespace, Group: w.group.Name()}
}

func (e *Evaluator) evaluateRetirement(ctx context.Context, w *worker, deleted time.Time) {
	if !w.lease.Valid() {
		rules.DefaultEvalIterationFunc(ctx, w.group, deleted)
		return
	}
	// A group may have been recreated between polls during the staleness
	// delay. Recheck the bucket before claiming the final pass.
	read, cancel := context.WithTimeout(ctx, e.opts.Timeout)
	_, err := e.opts.Store.Get(read, e.ownershipKey(w))
	cancel()
	if !errors.Is(err, rulestore.ErrGroupNotFound) {
		if err != nil && ctx.Err() == nil {
			e.opts.Logger.Warn("confirm rule group deletion", "group", w.lease.Key, "err", err)
		}
		return
	}
	evaluate := func(owned context.Context, stampTick time.Time) {
		owned, err := e.rulerWriteContext(owned, w, stampTick)
		if err != nil {
			e.opts.Logger.Warn("activate ruler generation for retirement", "group", w.lease.Key, "err", err)
			return
		}
		rules.DefaultEvalIterationFunc(owned, w.group, deleted)
	}
	if e.s3Ownership != nil {
		err = e.s3Ownership.RetireAt(ctx, w.lease, deleted, evaluate)
	} else {
		err = e.opts.Ownership.Retire(ctx, w.lease, func(owned context.Context) { evaluate(owned, deleted) })
	}
	if err != nil && ctx.Err() == nil {
		e.opts.Logger.Warn("retire owned rule group", "group", w.lease.Key, "err", err)
	}
}

func (e *Evaluator) observeSlot(ctx context.Context, w *worker, err error) {
	if err == nil || ctx.Err() != nil {
		return
	}
	switch {
	case errors.Is(err, rulelease.ErrClaimed):
		e.ownership.slots.WithLabelValues("duplicate").Inc()
	case errors.Is(err, rulelease.ErrExpired):
		e.ownership.slots.WithLabelValues("expired").Inc()
	default:
		e.ownership.slots.WithLabelValues("error").Inc()
		e.opts.Logger.Warn("claim rule evaluation", "group", w.lease.Key, "err", err)
	}
}

// A promoted worker first runs an interrupted tick, or the latest due tick
// if an existing group was between evaluations when its lease changed.
func (e *Evaluator) scheduleS3(ctx context.Context, w *worker) {
	interval := w.group.Interval()
	tick := w.slot(e.now()).Add(interval)
	for {
		pending, last, err := e.s3Ownership.Recovery(ctx, w.lease)
		e.observeSlot(ctx, w, err)
		if err == nil {
			if !pending.IsZero() {
				tick = pending
			} else if due := w.slot(e.now()); !last.IsZero() && due.After(last) {
				tick = due
			}
			break
		}
		if !waitUntil(ctx, e.now().Add(e.opts.PollInterval), e.now) {
			return
		}
	}
	for waitUntil(ctx, tick, e.now) {
		if err := e.evaluateTick(ctx, w, tick); err != nil && !errors.Is(err, rulelease.ErrClaimed) {
			// A temporary outage before the first effect leaves the
			// scheduled timestamp eligible for retry in this epoch.
			if !waitUntil(ctx, e.now().Add(e.opts.PollInterval), e.now) {
				return
			}
			continue
		}
		tick = tick.Add(interval)
		if latest := w.slot(e.now()); latest.After(tick) {
			e.ownership.slots.WithLabelValues("elapsed").Add(float64(latest.Sub(tick) / interval))
			tick = latest
		}
	}
}
