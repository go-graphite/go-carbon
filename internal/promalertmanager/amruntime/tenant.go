package amruntime

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/alertmanager/api"
	"github.com/prometheus/alertmanager/cluster"
	"github.com/prometheus/alertmanager/config"
	"github.com/prometheus/alertmanager/dispatch"
	"github.com/prometheus/alertmanager/eventrecorder"
	"github.com/prometheus/alertmanager/featurecontrol"
	"github.com/prometheus/alertmanager/inhibit"
	"github.com/prometheus/alertmanager/marker"
	"github.com/prometheus/alertmanager/notify"
	"github.com/prometheus/alertmanager/provider"
	"github.com/prometheus/alertmanager/provider/mem"
	"github.com/prometheus/alertmanager/silence"
	"github.com/prometheus/alertmanager/template"
	"github.com/prometheus/alertmanager/timeinterval"
	"github.com/prometheus/alertmanager/types"
	"github.com/prometheus/client_golang/prometheus"
	common "github.com/prometheus/common/config"
	"github.com/prometheus/common/model"
	"github.com/prometheus/common/route"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertsapi"
	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
)

type tenantRuntime struct {
	// Requests hold the read lock for their lifetime. Reload and removal
	// drain them before changing the dispatcher or closing the provider.
	mu sync.RWMutex

	logger        *slog.Logger
	state         *alertsapi.RuntimeState
	authority     *deliveryAuthority
	alerts        *mem.Alerts
	peerAlerts    *replicatedProvider
	replica       *replicaSource
	handler       http.Handler
	api           *api.API
	marker        marker.GroupMarker
	pipelines     *notify.PipelineBuilder
	config        []byte
	dispatcher    *dispatch.Dispatcher
	pipeline      *runningPipeline
	silencer      *silence.Silencer
	alertStatus   *tenantAlertStatus
	inhibitor     *inhibit.Inhibitor
	inhibitorDone chan struct{}
}

func (r *Runtime) startTenant(ctx context.Context, id string, obj alertstore.Config, checkpoint *alertstore.Checkpoint, authority *deliveryAuthority) (*tenantRuntime, error) {
	logger := r.opts.Logger.With("tenant", id)
	reg := prometheus.NewRegistry()
	var state *alertsapi.RuntimeState
	var err error
	if checkpoint == nil {
		state, err = alertsapi.LoadRuntimeState(ctx, r.opts.Store, id, r.opts.Retention, logger, reg)
	} else {
		state, err = alertsapi.RestoreRuntimeState(id, *checkpoint, r.opts.Retention, logger, reg)
	}
	if err != nil {
		return nil, err
	}
	return r.startTenantWithState(id, obj, state, authority, reg, logger)
}

func (r *Runtime) startTenantWithState(id string, obj alertstore.Config, state *alertsapi.RuntimeState,
	authority *deliveryAuthority, reg *prometheus.Registry, logger *slog.Logger,
) (*tenantRuntime, error) {
	recorder := eventrecorder.NopRecorder()
	silencer := silence.NewSilencer(state.Silences, logger, recorder)
	alertStatus := &tenantAlertStatus{Silencer: silencer, alerts: make(map[model.Fingerprint]dispatchedAlertStatus)}
	alerts, err := mem.NewAlerts(context.Background(), 30*time.Second, 0, alertStatus, logger, recorder, reg, featurecontrol.NoopFlags{})
	if err != nil {
		return nil, err
	}
	t := &tenantRuntime{
		logger: logger, state: state, authority: authority, alerts: alerts, marker: marker.NewGroupMarker(), silencer: silencer,
		pipelines: notify.NewPipelineBuilder(reg, featurecontrol.NoopFlags{}, recorder), alertStatus: alertStatus,
	}
	var apiAlerts provider.Alerts = alerts
	if r.replication != nil {
		t.peerAlerts = &replicatedProvider{Alerts: alerts}
		apiAlerts = t.peerAlerts
	}
	requestDuration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "alertmanager_http_request_duration_seconds",
		Help: "Time spent serving the Alertmanager API.",
	}, []string{"handler", "method", "code"})
	reg.MustRegister(requestDuration)
	t.api, err = api.New(api.Options{
		Alerts: apiAlerts, Silences: state.Silences, GroupMutedFunc: t.marker.Muted,
		Logger: logger, Registry: reg, Peer: tenantStatus{}, RequestDuration: requestDuration,
		GroupFunc: func(ctx context.Context, rf func(*dispatch.Route) bool, af func(*types.Alert, time.Time) bool) (dispatch.AlertGroups, map[model.Fingerprint][]string, error) {
			return t.dispatcher.Groups(ctx, rf, af)
		},
	})
	if err == nil {
		t.handler = t.api.Register(route.New().WithPrefix(Prefix), Prefix)
		err = r.apply(t, id, obj)
	}
	if err != nil {
		alerts.Close()
		return nil, err
	}
	return t, nil
}

// A newer full transfer describes the owner's pending set, including alerts
// already removed by its provider GC. Keep the two mergeable native states
// and replace the passive provider before applying that set.
func (r *Runtime) resetStandbyAlerts(t *tenantRuntime, id string, obj alertstore.Config) (*tenantRuntime, error) {
	next, err := r.startTenantWithState(id, obj, t.state, nil, prometheus.NewRegistry(), t.logger)
	if err != nil {
		return nil, err
	}
	t.close()
	return next, nil
}

func (r *Runtime) apply(t *tenantRuntime, id string, obj alertstore.Config) error {
	return r.configure(t, id, obj, t.authority)
}

func (r *Runtime) configure(t *tenantRuntime, id string, obj alertstore.Config, authority *deliveryAuthority) error {
	encoded := obj.Encode()
	if t.authority == authority && bytes.Equal(encoded, t.config) {
		return nil
	}
	cfg, err := alertsapi.ParseRuntimeConfig(obj.RawConfig)
	if err != nil {
		return err
	}
	tmpl, err := loadTemplates(id, obj.Templates, cfg.Templates)
	if err != nil {
		return err
	}
	tmpl.ExternalURL = r.opts.ExternalURL

	routes := dispatch.NewRoute(cfg.Route, nil)
	used := make(map[string]bool)
	routes.Walk(func(route *dispatch.Route) { used[route.RouteOpts.Receiver] = true })
	integrations := make(map[string][]notify.Integration, len(used))
	if r.opts.Ownership == nil || authority != nil {
		for _, receiver := range cfg.Receivers {
			if !used[receiver.Name] {
				continue
			}
			integrations[receiver.Name], err = r.shadowIntegrations(receiver, tmpl, t.logger, authority)
			if err != nil {
				return fmt.Errorf("build receiver %q: %w", receiver.Name, err)
			}
		}
	} else if r.replication != nil {
		// Run the stock grouping and muting stages on the standby so
		// replicated alerts appear in the API. Only the owner has notifiers.
		for receiver := range used {
			integrations[receiver] = nil
		}
	}
	intervals := make(map[string][]timeinterval.TimeInterval)
	for _, interval := range cfg.MuteTimeIntervals {
		intervals[interval.Name] = interval.TimeIntervals
	}
	for _, interval := range cfg.TimeIntervals {
		intervals[interval.Name] = interval.TimeIntervals
	}

	// Prepare the replacement before pausing this tenant's requests. Retain the
	// existing provider and checkpoint state across config changes.
	t.mu.Lock()
	defer t.mu.Unlock()
	t.stopDispatch()
	t.authority = authority
	recorder := eventrecorder.NopRecorder()
	inhibitor := inhibit.NewInhibitor(t.alerts, cfg.InhibitRules, t.logger, recorder)
	pipeline := &runningPipeline{Stage: t.pipelines.New(integrations, func() time.Duration { return 0 }, inhibitor,
		t.silencer, timeinterval.NewIntervener(intervals), t.marker, t.state.NotificationLog, nil), alertStatus: t.alertStatus}
	dispatcher := dispatch.NewDispatcher(t.alerts, routes, pipeline, t.marker,
		func(d time.Duration) time.Duration { return max(d, notify.MinTimeout) },
		30*time.Second, nil, t.logger, recorder, nil)

	done := make(chan struct{})
	go func() {
		defer close(done)
		inhibitor.Run()
	}()
	inhibitor.WaitForLoading()
	go dispatcher.Run(r.now())
	dispatcher.WaitForLoading()
	t.dispatcher = dispatcher
	t.pipeline = pipeline
	t.inhibitor = inhibitor
	t.inhibitorDone = done
	t.api.Update(mimirAPIConfig(cfg), t.alertStatus.forAPI)
	t.config = encoded
	return nil
}

// Project newer upstream defaults and receiver labels out of the config that
// the v2 API presents to Mimir clients. Dispatch uses the full parsed config.
func mimirAPIConfig(cfg *config.Config) *config.Config {
	apiConfig := *cfg
	global := *cfg.Global
	if global.SMTPTLSConfig != nil && *global.SMTPTLSConfig == (common.TLSConfig{}) {
		global.SMTPTLSConfig = nil
	}
	global.SlackAppURL = nil
	global.RocketchatAPIURL = nil
	apiConfig.Global = &global
	apiConfig.Receivers = slices.Clone(cfg.Receivers)
	for i := range apiConfig.Receivers {
		apiConfig.Receivers[i].Labels = nil
	}
	return &apiConfig
}

// Only the operator's shadow sink can receive deliveries. The tenant's HTTP
// client settings (including credentials and proxies) are never used.
func (r *Runtime) shadowIntegrations(receiver config.Receiver, tmpl *template.Template, logger *slog.Logger, authority *deliveryAuthority) ([]notify.Integration, error) {
	var integrations []notify.Integration
	for i, webhookConfig := range receiver.WebhookConfigs {
		target, err := url.Parse(string(webhookConfig.URL))
		if err != nil || r.opts.ShadowAddress == "" || target.Scheme != "http" ||
			target.Host != r.opts.ShadowAddress || target.User != nil {
			continue
		}
		copy := *webhookConfig
		httpConfig := common.DefaultHTTPClientConfig
		httpConfig.FollowRedirects = false
		copy.HTTPConfig = &httpConfig
		notifier, err := newShadowWebhook(&copy, tmpl, logger, common.WithDialContextFunc(r.dialShadow), common.WithKeepAlivesDisabled())
		if err != nil {
			return nil, err
		}
		if authority != nil {
			notifier = ownedNotifier{Notifier: notifier, authority: authority}
		}
		integrations = append(integrations, notify.NewIntegration(notifier, &copy, "webhook", i, receiver.Name))
	}
	return integrations, nil
}

func (r *Runtime) dialShadow(ctx context.Context, network, address string) (net.Conn, error) {
	if address != r.opts.ShadowAddress {
		return nil, fmt.Errorf("delivery target differs from the configured shadow address")
	}
	return (&net.Dialer{}).DialContext(ctx, network, address)
}

// Dispatcher.Stop cancels aggregation groups without joining their notification
// stages. Wait for in-flight stages and refuse new ones before checkpointing.
type runningPipeline struct {
	notify.Stage
	mu          sync.RWMutex
	closed      bool
	alertStatus *tenantAlertStatus
}

func (p *runningPipeline) Exec(ctx context.Context, logger *slog.Logger, alerts ...*types.Alert) (context.Context, []*types.Alert, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return ctx, nil, context.Canceled
	}
	if m, ok := marker.FromContext(ctx); ok {
		ctx = marker.WithContext(ctx, dispatchAlertMarker{AlertMarker: m, status: p.alertStatus})
	}
	return p.Stage.Exec(ctx, logger, alerts...)
}

func (p *runningPipeline) stop() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
}

func (t *tenantRuntime) stopDispatch() {
	if t.dispatcher != nil {
		t.dispatcher.Stop()
		t.pipeline.stop()
		t.inhibitor.Stop()
		<-t.inhibitorDone
	}
}

func (t *tenantRuntime) close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.stopDispatch()
	t.alerts.Close()
}

// A loaded tenant exposes readiness without advertising a gossip cluster.
type tenantStatus struct{}

func (tenantStatus) Name() string                   { return "" }
func (tenantStatus) Status() string                 { return "ready" }
func (tenantStatus) Peers() []cluster.ClusterMember { return nil }

func loadTemplates(id string, files []alertstore.Template, patterns []string) (*template.Template, error) {
	tmpl, err := template.FromGlobs(nil, alertsapi.RuntimeTemplateFunctions(id))
	if err != nil {
		return nil, err
	}
	files = slices.Clone(files)
	slices.SortFunc(files, func(a, b alertstore.Template) int { return strings.Compare(a.Name, b.Name) })
	for _, pattern := range patterns {
		if path.Base(pattern) != pattern || pattern == "." || pattern == ".." {
			return nil, fmt.Errorf("invalid template pattern %q", pattern)
		}
		if _, err := path.Match(pattern, ""); err != nil {
			return nil, fmt.Errorf("invalid template pattern %q: %w", pattern, err)
		}
		for _, file := range files {
			if file.Name == "." || file.Name == ".." || path.Base(file.Name) != file.Name {
				return nil, fmt.Errorf("invalid template name %q", file.Name)
			}
			match, _ := path.Match(pattern, file.Name)
			if match {
				if err := tmpl.Parse(strings.NewReader(file.Body)); err != nil {
					return nil, fmt.Errorf("template %q: %w", file.Name, err)
				}
			}
		}
	}
	return tmpl, nil
}
