// Package ruler evaluates one tenant's stored Prometheus rules.
package ruler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"path"
	"sync"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/rulefmt"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/rules"

	"github.com/go-graphite/go-carbon/internal/promruler/rulefederation"
	"github.com/go-graphite/go-carbon/internal/promruler/rulelease"
	"github.com/go-graphite/go-carbon/internal/promruler/rulenotify"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestate"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

// Options configures one replica. QueryURL and WriteURL are full API endpoints.
// Acknowledged writes must be visible to instant queries of the owner tenant.
// An optional ReadURL is the owner tenant's full Prometheus remote-read endpoint.
type Options struct {
	Store                 rulestore.Store
	Tenant                string
	QueryURL, WriteURL    string
	WriteBearerTokenFile  string
	WriteRulerGenerations bool
	ReadURL               string
	ForGracePeriod        time.Duration
	ForOutageTolerance    time.Duration
	ResendDelay           time.Duration
	QueryResultFormat     string
	RuleFederation        bool
	FederationGrants      rulefederation.Grants
	TenantFederation      bool
	MaxRequestTenants     int
	WriteBatchSamples     int
	WriteBatchBytes       int
	RulePath              string
	Interval, QueryOffset time.Duration
	PollInterval, Timeout time.Duration
	Logger                *slog.Logger
	Notification          *rulenotify.Config
	Ownership             rulelease.Store
	OwnerRoutingURL       string
}

type Evaluator struct {
	opts         Options
	ctx          context.Context
	cancel       context.CancelFunc
	loader       groupLoader
	manager      *rules.Manager
	prom         *rules.ManagerOptions
	state        *rulestate.Reader
	notify       *rulenotify.Tenant
	ownership    *ownershipMetrics
	s3Ownership  *rulelease.S3
	ownerRouting *ownerRouting
	writer       *remoteSink

	reload sync.Mutex   // guards the group loader and serializes refreshes
	mu     sync.RWMutex // guards publication and runtime API reads
	groups map[string]*worker

	// These are functions so evaluation tests can supply pinned ticks without
	// wall-clock sleeps or exposing a control endpoint on the live CLI.
	runGroup func(context.Context, *worker)
	now      func() time.Time
}

type worker struct {
	group     *rules.Group
	namespace string
	sources   *federationSources
	aligned   bool
	retired   bool
	lease     rulelease.Token
	activated bool // owned by the worker goroutine
	warmups   int  // owned by the worker goroutine
	cancel    context.CancelFunc
	done      chan struct{}
}

func New(ctx context.Context, opts Options) (*Evaluator, error) {
	s3Ownership, _ := opts.Ownership.(*rulelease.S3)
	var routing *ownerRouting
	if opts.OwnerRoutingURL != "" {
		if s3Ownership == nil {
			return nil, errors.New("owner routing requires S3 rule ownership")
		}
		if _, err := runtimeEndpoint(opts.OwnerRoutingURL); err != nil {
			return nil, err
		}
		var err error
		routing, err = newOwnerRouting(s3Ownership.RuntimeRoster, opts.WriteBearerTokenFile, opts.Tenant)
		if err != nil {
			return nil, err
		}
	}
	if s3Ownership != nil && !opts.WriteRulerGenerations {
		return nil, errors.New("S3 rule ownership requires ruler generation writeback")
	}
	if opts.Ownership != nil && s3Ownership == nil && opts.Notification != nil {
		return nil, errors.New("local rule ownership requires shadow writeback and disabled notifications")
	}
	if opts.WriteRulerGenerations && (opts.Ownership == nil || opts.WriteBearerTokenFile == "") {
		return nil, errors.New("ruler generation writeback requires group ownership and a dedicated write bearer token file")
	}
	if opts.Tenant == "" {
		return nil, errors.New("tenant must be nonempty")
	}
	if err := rulestore.ValidateTenant(opts.Tenant); err != nil {
		return nil, err
	}
	if opts.Store.Bucket == nil || opts.Interval <= 0 || opts.PollInterval <= 0 ||
		opts.Timeout <= 0 || opts.QueryOffset < 0 {
		return nil, errors.New("a bucket and positive intervals and timeout are required, and the query offset must be nonnegative")
	}
	query, err := parseEndpoint(opts.QueryURL)
	if err != nil {
		return nil, fmt.Errorf("query URL: %w", err)
	}
	write, err := parseEndpoint(opts.WriteURL)
	if err != nil {
		return nil, fmt.Errorf("write URL: %w", err)
	}
	var state *rulestate.Reader
	if opts.ForGracePeriod < 0 || opts.ForOutageTolerance < 0 || opts.ResendDelay < 0 {
		return nil, errors.New("alert state recovery and resend durations must be nonnegative")
	}
	if opts.ReadURL != "" {
		read, err := parseEndpoint(opts.ReadURL)
		if err != nil {
			return nil, fmt.Errorf("read URL: %w", err)
		}
		state = rulestate.NewReader(read.String(), opts.Tenant, opts.Timeout)
	} else if opts.ResendDelay == 0 {
		opts.ResendDelay = rulestate.DefaultResendDelay
	}
	if opts.WriteBatchSamples < 0 || opts.WriteBatchBytes < 0 {
		return nil, errors.New("remote-write batch sample and byte limits must be nonnegative")
	}
	if opts.WriteBatchBytes == 0 {
		opts.WriteBatchBytes = DefaultWriteBatchBytes
	}
	if !fitsWriteBatch(1, opts.WriteBatchBytes) {
		return nil, errors.New("remote-write batch byte limit is too small")
	}
	sink, err := newRemoteSink(write, opts.Tenant, opts.Timeout, writeBatchLimits{
		samples: opts.WriteBatchSamples, bytes: opts.WriteBatchBytes,
	}, opts.WriteBearerTokenFile, opts.WriteRulerGenerations)
	if err != nil {
		return nil, fmt.Errorf("configure rule writeback: %w", err)
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	queryFunc, err := queryThrough(ctx, query.String(), opts)
	if err != nil {
		return nil, err
	}
	if opts.RulePath == "" {
		opts.RulePath = "data-ruler"
	}

	ctx, cancel := context.WithCancel(ctx)
	e := &Evaluator{
		opts: opts, ctx: ctx, cancel: cancel, groups: make(map[string]*worker),
		loader:       groupLoader{parser: parser.NewParser(parser.Options{})},
		now:          time.Now,
		state:        state,
		writer:       sink,
		s3Ownership:  s3Ownership,
		ownerRouting: routing,
	}
	if opts.Ownership != nil {
		e.ownership = newOwnershipMetrics()
	}
	e.prom = &rules.ManagerOptions{
		Context:                ctx,
		Logger:                 opts.Logger,
		ExternalURL:            &url.URL{},
		Appendable:             sink,
		QueryFunc:              queryFunc,
		DefaultRuleQueryOffset: func() time.Duration { return opts.QueryOffset },
		NotifyFunc:             func(context.Context, string, ...*rules.Alert) {},
		ResendDelay:            opts.ResendDelay,
		GroupLoader:            &e.loader,
		Parser:                 e.loader.parser,
		// Isolate metric state from the host application's default registry.
		Metrics: rules.NewGroupMetrics(nil),
	}
	if opts.Notification != nil {
		n, err := rulenotify.NewTenant(opts.Tenant, *opts.Notification, opts.Logger, s3Ownership)
		if err != nil {
			cancel()
			return nil, fmt.Errorf("configure rule notifications: %w", err)
		}
		e.notify = n
		e.prom.ExternalURL = n.ExternalURL()
		e.prom.NotifyFunc = n.Notify()
	}
	e.manager = rules.NewManager(e.prom)
	e.runGroup = e.schedule
	return e, nil
}

// Refresh loads and validates the whole tenant before replacing any worker.
// Changed and removed workers are cancelled before their state is transferred.
func (e *Evaluator) Refresh(ctx context.Context) error {
	e.reload.Lock()
	defer e.reload.Unlock()

	if err := e.ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, e.opts.Timeout)
	defer cancel()
	stop := context.AfterFunc(e.ctx, cancel)
	defer stop()
	config, err := e.opts.Store.List(ctx, e.opts.Tenant, "")
	if err != nil {
		return err
	}

	next, err := e.load(config)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	var relinquish map[string]string
	if e.ownership != nil {
		relinquish, err = e.place(ctx, next)
		if err != nil {
			return err
		}
	}

	// Cancel all replaced workers first so slow work drains in parallel.
	for key, prev := range e.groups {
		cur := next[key]
		switch {
		case prev.retired && cur == nil && relinquish[key] == "":
			select {
			case <-prev.done:
			default:
				next[key] = prev
			}
			continue
		case cur != nil && !prev.retired && cur.lease == prev.lease && cur.aligned == prev.aligned &&
			cur.sources.sameConfig(prev.sources) && cur.group.Equals(prev.group):
			next[key] = prev
			continue
		default:
			prev.cancel()
		}
	}
	for key, prev := range e.groups {
		cur := next[key]
		if cur == prev {
			continue
		}
		<-prev.done
		if cur == nil && !prev.retired && relinquish[key] == "" {
			cur = e.retire(prev)
			next[key] = cur
		}
		if cur != nil && !prev.retired && cur.lease == prev.lease {
			cur.group.CopyState(prev.group)
		}
	}
	if e.ownership != nil {
		e.finishPlacement(next, relinquish)
	}
	e.groups = next
	for _, cur := range next {
		if cur.done == nil {
			e.start(cur)
		}
	}
	return nil
}

// Poll reloads config until cancellation. A bad refresh keeps the last
// successfully loaded snapshot active.
func (e *Evaluator) Poll() {
	ticker := time.NewTicker(e.opts.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-e.ctx.Done():
			return
		case <-ticker.C:
			if err := e.Refresh(e.ctx); err != nil && e.ctx.Err() == nil {
				e.opts.Logger.Warn("reload rule configuration", "err", err)
			}
		}
	}
}

func (e *Evaluator) Close() {
	e.cancel()
	if e.ownerRouting != nil {
		e.ownerRouting.client.CloseIdleConnections()
	}
	e.reload.Lock()
	defer e.reload.Unlock()
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, w := range e.groups {
		<-w.done
	}
	if e.ownership != nil {
		e.leave()
	}
	clear(e.groups)
	if e.notify != nil {
		e.notify.Close()
	}
}

func (e *Evaluator) load(config []rulestore.Group) (map[string]*worker, error) {
	e.loader.files = make(map[string]*rulefmt.RuleGroups)
	defer func() { e.loader.files = nil }()
	names := make([]string, 0)
	next := make(map[string]*worker, len(config))
	for _, cfg := range config {
		if !e.opts.RuleFederation && len(cfg.SourceTenants) != 0 {
			continue
		}
		formatted, err := formatGroup(cfg, e.loader.parser)
		if err != nil {
			return nil, fmt.Errorf("namespace %q group %q: %w", cfg.Namespace, cfg.Name, err)
		}

		// Mimir's logical filename is part of the upstream phase hash. It
		// never refers to a file on the evaluator's filesystem.
		filename := path.Join(e.opts.RulePath, e.opts.Tenant) + "/" + url.PathEscape(cfg.Namespace)
		if e.loader.files[filename] == nil {
			e.loader.files[filename] = &rulefmt.RuleGroups{}
			names = append(names, filename)
		}
		file := e.loader.files[filename]
		file.Groups = append(file.Groups, formatted)
		next[rules.GroupKey(filename, cfg.Name)] = &worker{
			namespace: cfg.Namespace, aligned: cfg.AlignEvaluationTimeOnInterval,
			sources: newFederationSources(cfg.SourceTenants),
		}
	}
	groups, problems := e.manager.LoadGroups(e.opts.Interval, labels.EmptyLabels(), e.prom.ExternalURL.String(), nil, false, names...)
	if len(problems) > 0 {
		return nil, errors.Join(problems...)
	}
	for key, group := range groups {
		next[key].group = group
		if e.state != nil && group.HasAlertingRules() {
			next[key].warmups = 2
			continue
		}
		for _, alert := range group.AlertingRules() {
			alert.SetRestored(true)
		}
	}
	return next, nil
}

func (e *Evaluator) start(w *worker) {
	ctx, cancel := context.WithCancel(e.ctx)
	w.cancel = cancel
	w.done = make(chan struct{})
	go func() {
		defer close(w.done)
		if w.retired {
			deleted := e.now()
			if waitUntil(ctx, deleted.Add(2*w.group.Interval()), e.now) {
				e.evaluateRetirement(ctx, w, deleted)
			}
			return
		}
		e.runGroup(ctx, w)
	}()
}

func (e *Evaluator) retire(w *worker) *worker {
	g := w.group
	offset := g.QueryOffset()
	return &worker{
		group: rules.NewGroup(rules.GroupOptions{
			Name: g.Name(), File: g.File(), Interval: g.Interval(),
			QueryOffset: &offset, Opts: e.prom,
		}),
		retired:   true,
		namespace: w.namespace,
		lease:     w.lease,
	}
}

func (w *worker) slot(now time.Time) time.Time {
	if !w.aligned {
		return w.group.EvalTimestamp(now.UnixNano())
	}
	nanos := now.UnixNano()
	interval := int64(w.group.Interval())
	rem := nanos % interval
	if rem < 0 {
		rem += interval
	}
	return time.Unix(0, nanos-rem).UTC()
}

func (e *Evaluator) schedule(ctx context.Context, w *worker) {
	if e.s3Ownership != nil {
		e.scheduleS3(ctx, w)
		return
	}
	interval := w.group.Interval()
	tick := w.slot(e.now()).Add(interval)
	for waitUntil(ctx, tick, e.now) {
		// If a query outlives its interval, skip elapsed slots.
		if latest := w.slot(e.now()); latest.After(tick) {
			if e.ownership != nil {
				e.ownership.slots.WithLabelValues("elapsed").Add(float64(latest.Sub(tick) / interval))
			}
			tick = latest
		}
		e.evaluateTick(ctx, w, tick)
		tick = tick.Add(interval)
	}
}

// Match the upstream restore window: evaluate twice to populate alert
// instances and recording-rule dependencies before reading persisted clocks.
func (e *Evaluator) evaluateTick(ctx context.Context, w *worker, tick time.Time) error {
	if w.sources != nil {
		ctx = context.WithValue(ctx, federationKey{}, w.sources)
	}
	if w.lease.Valid() {
		var pending rulenotify.Pending
		err := e.opts.Ownership.Run(ctx, w.lease, tick, func(owned context.Context) {
			owned, err := e.rulerWriteContext(owned, w, tick)
			if err != nil {
				e.opts.Logger.Warn("activate ruler generation", "group", w.lease.Key, "err", err)
				return
			}
			if e.s3Ownership != nil && e.notify != nil {
				owned = pending.Context(owned)
			}
			e.evaluate(owned, w, tick)
		})
		if err == nil && e.s3Ownership != nil && e.notify != nil {
			if err := e.notify.EnqueueOwned(ctx, w.lease, pending); err != nil && ctx.Err() == nil {
				e.opts.Logger.Warn("queue owned rule notifications", "group", w.lease.Key, "err", err)
			}
		}
		e.observeSlot(ctx, w, err)
		return err
	}
	e.evaluate(ctx, w, tick)
	return nil
}

func (e *Evaluator) evaluate(ctx context.Context, w *worker, tick time.Time) {
	rules.DefaultEvalIterationFunc(ctx, w.group, tick)
	if w.warmups == 0 {
		return
	}
	w.warmups--
	if w.warmups == 0 && ctx.Err() == nil {
		e.state.Restore(ctx, w.group, e.now(), e.opts.ForOutageTolerance, e.opts.ForGracePeriod)
	}
}

func waitUntil(ctx context.Context, tick time.Time, now func() time.Time) bool {
	timer := time.NewTimer(tick.Sub(now()))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return ctx.Err() == nil
	}
}

type groupLoader struct {
	files  map[string]*rulefmt.RuleGroups
	parser parser.Parser
}

func (l *groupLoader) Load(file string, _ bool, _ model.ValidationScheme) (*rulefmt.RuleGroups, []error) {
	return l.files[file], nil
}

func (l *groupLoader) Parse(query string) (parser.Expr, error) {
	return l.parser.ParseExpr(query)
}

func formatGroup(cfg rulestore.Group, p parser.Parser) (rulefmt.RuleGroup, error) {
	g := rulefmt.RuleGroup{Name: cfg.Name, Interval: model.Duration(cfg.Interval), Limit: int(cfg.Limit), Labels: labelMap(cfg.Labels)}
	switch {
	case len(cfg.Options) != 0:
		return g, errors.New("rule group options are unsupported")
	case cfg.Interval < 0 || cfg.QueryOffset < 0 || cfg.EvaluationDelay < 0 || cfg.Limit < 0:
		return g, errors.New("interval, offsets and limit must be nonnegative")
	case len(cfg.Rules) == 0:
		return g, errors.New("rule group has no rules")
	}
	for name, value := range g.Labels {
		if !model.UTF8Validation.IsValidLabelName(name) || name == model.MetricNameLabel || !model.LabelValue(value).IsValid() {
			return g, fmt.Errorf("invalid group label %q", name)
		}
	}
	if offset := cfg.EffectiveOffset(0); offset != 0 {
		duration := model.Duration(offset)
		g.QueryOffset = &duration
	}
	g.Rules = make([]rulefmt.Rule, 0, len(cfg.Rules))
	for i, r := range cfg.Rules {
		rule := rulefmt.Rule{
			Expr: r.Expr, Record: r.Record, Alert: r.Alert,
			For: model.Duration(r.For), KeepFiringFor: model.Duration(r.KeepFiringFor),
			Labels: labelMap(r.Labels), Annotations: labelMap(r.Annotations),
		}
		if r.For < 0 || r.KeepFiringFor < 0 {
			return g, fmt.Errorf("rule %d: alert durations must be nonnegative", i+1)
		}
		if problems := rule.Validate(rulefmt.RuleNode{}, model.UTF8Validation, p); len(problems) != 0 {
			return g, fmt.Errorf("rule %d: %w", i+1, &problems[0])
		}
		g.Rules = append(g.Rules, rule)
	}
	return g, nil
}

func labelMap(input []rulestore.Label) map[string]string {
	out := make(map[string]string, len(input))
	for _, kv := range input {
		out[kv.Name] = kv.Value
	}
	return out
}
