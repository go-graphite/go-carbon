package ruler

import (
	"cmp"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/rules"

	"github.com/go-graphite/go-carbon/internal/promruler/rulesapi"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

const (
	RulesPath  = "/prometheus/api/v1/rules"
	AlertsPath = "/prometheus/api/v1/alerts"
)

// Handler serves live state for the configured tenant. A proxy in front of the
// loopback listener must authenticate the tenant header.
func (e *Evaluator) Handler() http.Handler {
	mux := http.NewServeMux()
	for _, path := range []string{RulesPath, AlertsPath} {
		mux.HandleFunc(path, e.serveRuntime)
	}
	if e.ownerRouting != nil {
		mux.HandleFunc(ownerRuntimePath, e.serveOwnerRuntime)
	}
	if e.notify != nil {
		mux.Handle("GET /metrics", e.notify.MetricsHandler())
	} else if e.ownership != nil {
		mux.Handle("GET /metrics", e.ownership.handler())
	}
	return mux
}

func (e *Evaluator) serveRuntime(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	w.Header().Add("Vary", "Accept-Encoding")
	tenants := req.Header.Values(rulesapi.TenantHeader)
	if len(tenants) != 1 || tenants[0] == "" {
		http.Error(w, "no org id", http.StatusUnauthorized)
		return
	}
	tenant := tenants[0]
	if tenant != e.opts.Tenant {
		federation := e.opts.RuleFederation || e.opts.TenantFederation
		if !federation && (e.ownerRouting == nil || strings.Contains(tenant, "|")) {
			http.Error(w, "no org id", http.StatusUnauthorized)
			return
		}
		tenant = e.authorizeRuntimeScope(w, tenant)
		if tenant == "" {
			return
		}
	}
	if e.ownerRouting != nil && e.serveFleetRuntime(w, req, tenant) {
		return
	}
	filter, err := parseFilter(req.URL.Query())
	var data any
	if req.URL.Path == AlertsPath {
		data, err = e.alertState(), nil
	} else if err == nil {
		data = e.ruleState(filter)
	}
	writeRuntime(w, data, err)
}

func (e *Evaluator) authorizeRuntimeScope(w http.ResponseWriter, raw string) string {
	ids := strings.Split(raw, "|")
	for _, id := range ids {
		if err := rulestore.ValidateTenant(id); err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return ""
		}
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	maxTenants := e.opts.MaxRequestTenants
	if !e.opts.TenantFederation {
		maxTenants = 1
	}
	switch {
	case maxTenants > 0 && len(ids) > maxTenants:
		http.Error(w, fmt.Sprintf("too many tenant IDs present in the request. max: %d actual: %d", maxTenants, len(ids)), http.StatusUnprocessableEntity)
	case len(ids) != 1 || ids[0] == "":
		writeRuntime(w, nil, fmt.Errorf("no valid org id found"))
	case ids[0] != e.opts.Tenant && e.ownerRouting == nil:
		http.Error(w, "no org id", http.StatusUnauthorized)
	default:
		return ids[0]
	}
	return ""
}

func writeRuntime(w http.ResponseWriter, data any, err error) {
	reply := runtimeResponse{Status: "success", Data: data}
	status, contentType := http.StatusOK, "application/json"
	if err != nil {
		status, contentType = http.StatusBadRequest, "text/plain; charset=utf-8"
		reply = runtimeResponse{Status: "error", ErrorType: "bad_data", Error: err.Error()}
	}
	writeRuntimeResponse(w, status, contentType, reply)
}

func writeRuntimeResponse(w http.ResponseWriter, status int, contentType string, reply runtimeResponse) {
	body, err := json.Marshal(reply)
	if err != nil {
		http.Error(w, "encode rule state", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

type runtimeResponse struct {
	Status    string `json:"status"`
	Data      any    `json:"data"`
	ErrorType string `json:"errorType"`
	Error     string `json:"error"`
}

type ruleFilter struct {
	kind                 string
	excludeAlerts        bool
	limit                int
	token                string
	files, groups, names []string
}

func parseFilter(values url.Values) (ruleFilter, error) {
	return parseRuntimeFilter(values, false)
}

func parseRuntimeFilter(values url.Values, fleet bool) (ruleFilter, error) {
	f := ruleFilter{
		kind: strings.ToLower(values.Get("type")), token: values.Get("group_next_token"),
		files: values["file[]"], groups: values["rule_group[]"], names: values["rule_name[]"],
	}
	invalidType := f.kind != "" && f.kind != "alert" && f.kind != "record"
	if !fleet && invalidType {
		return f, fmt.Errorf("not supported value %q", values.Get("type"))
	}
	if raw := values.Get("exclude_alerts"); raw != "" {
		exclude, err := strconv.ParseBool(raw)
		if err != nil {
			return f, fmt.Errorf("invalid exclude_alerts parameter")
		}
		f.excludeAlerts = exclude
	}
	if raw := values.Get("group_limit"); raw != "" {
		bits := strconv.IntSize
		if fleet {
			bits = 32
		}
		limit, err := strconv.ParseInt(raw, 10, bits)
		if err != nil || limit < 0 {
			return f, fmt.Errorf("invalid group limit value")
		}
		f.limit = int(limit)
	}
	if fleet {
		if invalidType {
			return f, fmt.Errorf("not supported value %q", f.kind)
		}
		if !values.Has("file[]") {
			f.files = values["file"]
		}
		if !values.Has("rule_group[]") {
			f.groups = values["rule_group"]
		}
		if !values.Has("rule_name[]") {
			f.names = values["rule_name"]
		}
	}
	return f, nil
}

type ruleGroupView struct {
	Name           string    `json:"name"`
	File           string    `json:"file"`
	Rules          []any     `json:"rules"`
	Interval       float64   `json:"interval"`
	LastEvaluation time.Time `json:"lastEvaluation"`
	EvaluationTime float64   `json:"evaluationTime"`
	SourceTenants  []string  `json:"sourceTenants"`
}

type ruleStatus struct {
	Health         rules.RuleHealth `json:"health"`
	LastError      string           `json:"lastError"`
	Type           string           `json:"type"`
	LastEvaluation time.Time        `json:"lastEvaluation"`
	EvaluationTime float64          `json:"evaluationTime"`
}

type recordingView struct {
	Name   string        `json:"name"`
	Query  string        `json:"query"`
	Labels labels.Labels `json:"labels"`
	ruleStatus
}

type alertingView struct {
	State         string        `json:"state"`
	Name          string        `json:"name"`
	Query         string        `json:"query"`
	Duration      float64       `json:"duration"`
	KeepFiringFor float64       `json:"keepFiringFor"`
	Labels        labels.Labels `json:"labels"`
	Annotations   labels.Labels `json:"annotations"`
	Alerts        []alertView   `json:"alerts"`
	ruleStatus
}

type alertView struct {
	Labels          labels.Labels `json:"labels"`
	Annotations     labels.Labels `json:"annotations"`
	State           string        `json:"state"`
	ActiveAt        time.Time     `json:"activeAt"`
	KeepFiringSince *time.Time    `json:"keepFiringSince,omitempty"`
	Value           string        `json:"value"`
}

type rulesView struct {
	Groups    []ruleGroupView `json:"groups"`
	NextToken string          `json:"groupNextToken,omitempty"`
}

type alertsView struct {
	Alerts []alertView `json:"alerts"`
}

// orderedGroups is called under a read lock. Keeping this lock through state
// extraction prevents readers from observing upstream alert pointers while
// CopyState transfers ownership to a new worker.
func (e *Evaluator) orderedGroups() []*worker {
	ordered := make([]*worker, 0, len(e.groups))
	for _, w := range e.groups {
		if !w.retired {
			ordered = append(ordered, w)
		}
	}
	slices.SortFunc(ordered, func(a, b *worker) int {
		if c := cmp.Compare(a.namespace, b.namespace); c != 0 {
			return c
		}
		return cmp.Compare(a.group.Name(), b.group.Name())
	})
	return ordered
}

func (e *Evaluator) ruleState(f ruleFilter) rulesView {
	e.mu.RLock()
	defer e.mu.RUnlock()
	result := rulesView{Groups: make([]ruleGroupView, 0)}
	for _, w := range e.orderedGroups() {
		g := w.group
		token := base64.StdEncoding.EncodeToString([]byte(w.namespace + "/" + g.Name()))
		if token < f.token || !includes(f.files, w.namespace) || !includes(f.groups, g.Name()) {
			continue
		}
		view := groupView(w, f, false)
		if len(view.Rules) == 0 {
			continue
		}
		if f.limit > 0 && len(result.Groups) == f.limit {
			result.NextToken = token
			break
		}
		result.Groups = append(result.Groups, view)
	}
	return result
}

func groupView(w *worker, f ruleFilter, fleet bool) ruleGroupView {
	g := w.group
	view := ruleGroupView{
		Name: g.Name(), File: w.namespace, Interval: g.Interval().Seconds(),
		LastEvaluation: g.GetLastEvaluation().UTC(), EvaluationTime: g.GetEvaluationTime().Seconds(),
		SourceTenants: w.sources.runtime(),
	}
	for _, rule := range g.Rules() {
		if !includes(f.names, rule.Name()) {
			continue
		}
		status := ruleStatus{
			Health: rule.Health(), LastEvaluation: rule.GetEvaluationTimestamp().UTC(),
			EvaluationTime: rule.GetEvaluationDuration().Seconds(),
		}
		if err := rule.LastError(); err != nil {
			status.LastError = err.Error()
		}
		query := rule.Query().String()
		switch alert, isAlert := rule.(*rules.AlertingRule); {
		case isAlert && f.kind != "record":
			status.Type = "alerting"
			var alerts []alertView
			if !f.excludeAlerts {
				alerts = activeAlerts(alert, fleet)
			}
			state := alert.State()
			if state == rules.StateUnknown {
				state = rules.StateInactive
			}
			view.Rules = append(view.Rules, alertingView{
				State: state.String(), Name: rule.Name(), Query: query,
				Duration: alert.HoldDuration().Seconds(), KeepFiringFor: alert.KeepFiringFor().Seconds(),
				Labels: rule.Labels(), Annotations: alert.Annotations(), Alerts: alerts, ruleStatus: status,
			})
		case !isAlert && f.kind != "alert":
			status.Type = "recording"
			view.Rules = append(view.Rules, recordingView{
				Name: rule.Name(), Query: query, Labels: rule.Labels(), ruleStatus: status,
			})
		}
	}
	return view
}

func (e *Evaluator) alertState() alertsView {
	e.mu.RLock()
	defer e.mu.RUnlock()
	result := alertsView{Alerts: make([]alertView, 0)}
	for _, w := range e.orderedGroups() {
		for _, alert := range w.group.AlertingRules() {
			result.Alerts = append(result.Alerts, activeAlerts(alert, false)...)
		}
	}
	return result
}

func activeAlerts(rule *rules.AlertingRule, fleet bool) []alertView {
	alerts := rule.ActiveAlerts()
	slices.SortFunc(alerts, func(a, b *rules.Alert) int {
		return labels.Compare(a.Labels, b.Labels)
	})
	out := make([]alertView, 0, len(alerts))
	for _, alert := range alerts {
		view := alertView{
			Labels: alert.Labels, Annotations: alert.Annotations, State: alert.State.String(),
			ActiveAt: alert.ActiveAt.UTC(), Value: strconv.FormatFloat(alert.Value, 'e', -1, 64),
		}
		if fleet && !alert.KeepFiringSince.IsZero() {
			keepFiringSince := alert.KeepFiringSince.UTC()
			view.KeepFiringSince = &keepFiringSince
		}
		out = append(out, view)
	}
	return out
}

func includes(values []string, value string) bool {
	return len(values) == 0 || slices.Contains(values, value)
}
