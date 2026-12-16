package ruler

import (
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"slices"
	"strings"

	"golang.org/x/sync/errgroup"

	"github.com/go-graphite/go-carbon/internal/promruler/rulelease"
	"github.com/go-graphite/go-carbon/internal/promruler/rulesapi"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

const ownerRuntimePath = "/internal/promruler/runtime"

type ownerRouting struct {
	roster    func(context.Context) (rulelease.Roster, error)
	tokenFile string
	client    *http.Client
}

func newOwnerRouting(roster func(context.Context) (rulelease.Roster, error), tokenFile, tenant string) (*ownerRouting, error) {
	if _, err := ownerBearer(tokenFile, tenant); err != nil {
		return nil, err
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return &ownerRouting{
		roster: roster, tokenFile: tokenFile,
		client: &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
	}, nil
}

func runtimeEndpoint(origin string) (string, error) {
	u, err := url.Parse(origin)
	if err != nil || u.Hostname() == "" || u.User != nil || (u.Path != "" && u.Path != "/") ||
		u.RawPath != "" || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("owner routing URL must be a replica origin")
	}
	host, _ := netip.ParseAddr(u.Hostname())
	if u.Scheme != "https" && !(u.Scheme == "http" && host.IsLoopback()) {
		return "", errors.New("owner routing URL requires HTTPS or loopback HTTP")
	}
	u.Path = ownerRuntimePath
	return u.String(), nil
}

func ownerBearer(file, tenant string) (string, error) {
	raw, err := os.ReadFile(file)
	if err != nil {
		return "", fmt.Errorf("read owner routing bearer token: %w", err)
	}
	token := strings.TrimSpace(string(raw))
	if token == "" || strings.ContainsAny(token, " \t\r\n") {
		return "", errors.New("invalid owner routing bearer token")
	}
	// Scope the existing credential to this tenant's peer-read protocol.
	// Peers only receive the derived value, which cannot authorize writeback.
	mac := hmac.New(sha256.New, []byte(token))
	_, _ = io.WriteString(mac, "promruler/runtime/v1/"+tenant)
	return "Bearer " + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

type ownedGroup struct {
	Key        string        `json:"key"`
	Generation uint64        `json:"generation"`
	View       ruleGroupView `json:"group"`
}

// UnmarshalJSON restores the concrete rule views so an HTTP hop preserves
// both the public wire field order and the distinction between null and [].
func (v *ruleGroupView) UnmarshalJSON(body []byte) error {
	type fields ruleGroupView
	wire := struct {
		*fields
		Rules []json.RawMessage `json:"rules"`
	}{fields: (*fields)(v)}
	if err := json.Unmarshal(body, &wire); err != nil {
		return err
	}
	v.Rules = nil
	if wire.Rules != nil {
		v.Rules = make([]any, 0, len(wire.Rules))
	}
	for _, raw := range wire.Rules {
		var status struct{ Type string }
		if err := json.Unmarshal(raw, &status); err != nil {
			return err
		}
		switch status.Type {
		case "alerting":
			var rule alertingView
			if err := json.Unmarshal(raw, &rule); err != nil {
				return err
			}
			v.Rules = append(v.Rules, rule)
		case "recording":
			var rule recordingView
			if err := json.Unmarshal(raw, &rule); err != nil {
				return err
			}
			v.Rules = append(v.Rules, rule)
		default:
			return errors.New("invalid owner runtime rule type")
		}
	}
	return nil
}

func (e *Evaluator) localOwnedGroups() []ownedGroup {
	e.mu.RLock()
	defer e.mu.RUnlock()
	groups := make([]ownedGroup, 0, len(e.groups))
	for _, w := range e.groups {
		if !w.retired && w.lease.Valid() {
			groups = append(groups, ownedGroup{
				Key: w.lease.Key, Generation: w.lease.Epoch, View: groupView(w, ruleFilter{}, true),
			})
		}
	}
	return groups
}

func (e *Evaluator) serveOwnerRuntime(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	bearer, err := ownerBearer(e.ownerRouting.tokenFile, e.opts.Tenant)
	if err != nil {
		http.Error(w, "owner runtime unavailable", http.StatusServiceUnavailable)
		return
	}
	want := sha256.Sum256([]byte(bearer))
	got := sha256.Sum256([]byte(req.Header.Get("Authorization")))
	tenant := req.Header.Values(rulesapi.TenantHeader)
	if len(req.Header.Values("Authorization")) != 1 || subtle.ConstantTimeCompare(want[:], got[:]) != 1 ||
		len(tenant) != 1 || tenant[0] != e.opts.Tenant {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	body, err := json.Marshal(e.localOwnedGroups())
	if err != nil {
		http.Error(w, "encode rule state", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body)
}

func (e *Evaluator) serveFleetRuntime(w http.ResponseWriter, req *http.Request, tenant string) bool {
	ctx, cancel := context.WithTimeout(req.Context(), e.opts.Timeout)
	defer cancel()
	var roster rulelease.Roster
	var err error
	// The roster and peer credentials cover only this evaluator's tenant.
	// A different tenant has no rule state in this fleet.
	if tenant == e.opts.Tenant {
		roster, err = e.ownerRouting.roster(ctx)
		if err == nil && len(roster.Members) == 1 && roster.Members[0] == roster.Self {
			return false
		}
	}

	alerts := req.URL.Path == AlertsPath
	f := ruleFilter{}
	if !alerts {
		var parseErr error
		f, parseErr = parseRuntimeFilter(req.URL.Query(), true)
		if parseErr != nil {
			writeRuntime(w, nil, parseErr)
			return true
		}
	}
	var groups []ruleGroupView
	if tenant == e.opts.Tenant && err == nil {
		groups, err = e.fleetGroups(ctx, roster)
	}
	if err != nil {
		if e.opts.Logger != nil {
			e.opts.Logger.Warn("fetch ruler runtime state", "err", err)
		}
		writeRuntimeResponse(w, http.StatusInternalServerError, "application/json", runtimeResponse{
			Status: "error", ErrorType: "server_error", Error: "unable to retrieve rule state from owners",
		})
		return true
	}

	if alerts {
		result := alertsView{Alerts: make([]alertView, 0)}
		for _, group := range groups {
			for _, rule := range group.Rules {
				if alert, ok := rule.(alertingView); ok {
					result.Alerts = append(result.Alerts, alert.Alerts...)
				}
			}
		}
		writeRuntime(w, result, nil)
	} else {
		writeRuntime(w, fleetRules(groups, f), nil)
	}
	return true
}

func (e *Evaluator) fleetGroups(ctx context.Context, roster rulelease.Roster) ([]ruleGroupView, error) {
	if len(roster.Members) == 0 {
		return nil, errors.New("empty rule ownership roster")
	}
	bearer, err := ownerBearer(e.ownerRouting.tokenFile, e.opts.Tenant)
	if err != nil {
		return nil, err
	}

	replies := make([][]ownedGroup, len(roster.Members))
	fanout, ctx := errgroup.WithContext(ctx)
	for i, member := range roster.Members {
		fanout.Go(func() error {
			if member == roster.Self {
				replies[i] = e.localOwnedGroups()
				return nil
			}
			endpoint, err := runtimeEndpoint(roster.RuntimeURLs[member])
			if err != nil {
				return fmt.Errorf("rule owner %s: %w", member, err)
			}
			replies[i], err = e.ownerRouting.fetch(ctx, endpoint, e.opts.Tenant, bearer)
			if err != nil {
				return fmt.Errorf("rule owner %s: %w", member, err)
			}
			return nil
		})
	}
	if err := fanout.Wait(); err != nil {
		return nil, err
	}

	current := make(map[string]ownedGroup)
	for _, reply := range replies {
		for _, group := range reply {
			key, err := (rulestore.Key{Tenant: e.opts.Tenant, Namespace: group.View.File, Group: group.View.Name}).ObjectKey()
			if err != nil || key != group.Key || group.Generation == 0 {
				return nil, errors.New("invalid rule group identity from owner")
			}
			previous := current[group.Key]
			if previous.Generation < group.Generation {
				current[group.Key] = group
			}
		}
	}
	groups := make([]ruleGroupView, 0, len(current))
	for group := range maps.Values(current) {
		groups = append(groups, group.View)
	}
	slices.SortFunc(groups, compareRuleGroups)
	return groups, nil
}

func (r *ownerRouting) fetch(ctx context.Context, endpoint, tenant, bearer string) ([]ownedGroup, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set(rulesapi.TenantHeader, tenant)
	req.Header.Set("Authorization", bearer)
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("runtime read returned HTTP %d", resp.StatusCode)
	}
	var groups []ownedGroup
	decoder := json.NewDecoder(resp.Body)
	if err := decoder.Decode(&groups); err != nil {
		return nil, err
	}
	if groups == nil || decoder.Decode(new(json.RawMessage)) != io.EOF {
		return nil, errors.New("invalid owner runtime response")
	}
	return groups, nil
}

func fleetRules(groups []ruleGroupView, f ruleFilter) rulesView {
	result := rulesView{Groups: make([]ruleGroupView, 0)}
	start, legacy := fleetCursorStart(groups, f.token)
	for _, group := range groups[start:] {
		if (legacy != "" && group.File+"/"+group.Name < legacy) || !includes(f.files, group.File) || !includes(f.groups, group.Name) {
			continue
		}
		group.Rules = slices.DeleteFunc(group.Rules, func(value any) bool {
			switch rule := value.(type) {
			case recordingView:
				return f.kind == "alert" || !includes(f.names, rule.Name)
			case alertingView:
				return f.kind == "record" || !includes(f.names, rule.Name)
			default:
				return true
			}
		})
		if len(group.Rules) == 0 {
			continue
		}
		if f.limit > 0 && len(result.Groups) == f.limit {
			result.NextToken = fleetCursorToken(groups, group)
			break
		}
		if f.excludeAlerts {
			for i, value := range group.Rules {
				if alert, ok := value.(alertingView); ok {
					alert.Alerts = nil
					group.Rules[i] = alert
				}
			}
		}
		result.Groups = append(result.Groups, group)
	}
	return result
}

func compareRuleGroups(a, b ruleGroupView) int {
	if c := cmp.Compare(a.File, b.File); c != 0 {
		return c
	}
	return cmp.Compare(a.Name, b.Name)
}

const fleetCursorV1 = "v1."

func fleetCursorToken(groups []ruleGroupView, next ruleGroupView) string {
	key := next.File + "/" + next.Name
	for _, group := range groups {
		if compareRuleGroups(group, next) != 0 && group.File+"/"+group.Name == key {
			// A native payload always contains '/'. Encode both components
			// separately so this payload cannot also be a native cursor.
			encoding := base64.RawURLEncoding
			key = fleetCursorV1 + encoding.EncodeToString([]byte(next.File)) + "." + encoding.EncodeToString([]byte(next.Name))
			break
		}
	}
	return base64.URLEncoding.EncodeToString([]byte(key))
}

// fleetCursorStart returns the inclusive start in the merged, sorted inventory.
// If a native cursor has no recoverable identity, retain its legacy byte bound.
func fleetCursorStart(groups []ruleGroupView, token string) (int, string) {
	if token == "" {
		return 0, ""
	}
	decoded, err := base64.URLEncoding.DecodeString(token)
	key := string(decoded)
	var target ruleGroupView
	if payload, ok := strings.CutPrefix(key, fleetCursorV1); ok && err == nil {
		file, name, split := strings.Cut(payload, ".")
		rawFile, fileErr := base64.RawURLEncoding.DecodeString(file)
		rawName, nameErr := base64.RawURLEncoding.DecodeString(name)
		if split && fileErr == nil && nameErr == nil {
			target = ruleGroupView{File: string(rawFile), Name: string(rawName)}
			index, _ := slices.BinarySearchFunc(groups, target, compareRuleGroups)
			return index, ""
		}
	}
	// A native collision resolves to the earliest matching pair, even
	// when the request filters that pair out. Issued cursors carry the pair.
	for i, group := range groups {
		if group.File+"/"+group.Name == key {
			return i, ""
		}
	}
	// Native tokens with a single separator still identify a pair after
	// deletion. With several possible boundaries use the legacy fallback.
	if file, name, ok := strings.Cut(key, "/"); ok && err == nil && !strings.Contains(name, "/") {
		target = ruleGroupView{File: file, Name: name}
		index, _ := slices.BinarySearchFunc(groups, target, compareRuleGroups)
		return index, ""
	}
	return 0, key
}
