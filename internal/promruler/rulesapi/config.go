package rulesapi

import (
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/rulefmt"
	"github.com/prometheus/prometheus/promql/parser"
	"go.yaml.in/yaml/v3"

	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

type yamlGroup struct {
	Name                          string            `yaml:"name"`
	Interval                      model.Duration    `yaml:"interval,omitempty"`
	EvaluationDelay               *model.Duration   `yaml:"evaluation_delay,omitempty"`
	QueryOffset                   *model.Duration   `yaml:"query_offset,omitempty"`
	Limit                         int               `yaml:"limit,omitempty"`
	Rules                         []rulefmt.Rule    `yaml:"rules"`
	Labels                        map[string]string `yaml:"labels,omitempty"`
	SourceTenants                 []string          `yaml:"source_tenants,omitempty"`
	AlignEvaluationTimeOnInterval bool              `yaml:"align_evaluation_time_on_interval,omitempty"`
}

func routeKey(tenant string, vars map[string]string) (rulestore.Key, error) {
	namespace, err := url.PathUnescape(vars["namespace"])
	if err != nil {
		return rulestore.Key{}, err
	}
	group, err := url.PathUnescape(vars["group"])
	return rulestore.Key{Tenant: tenant, Namespace: namespace, Group: group}, err
}

func parseGroup(body []byte, federation bool, validation model.ValidationScheme) (rulestore.Group, error) {
	var input yamlGroup
	var nodes rulefmt.RuleGroupNode
	for _, target := range []any{&input, &nodes} {
		if err := yaml.Unmarshal(body, target); err != nil {
			return rulestore.Group{}, errors.New("unable to decode rule group")
		}
	}
	if err := validate(input, nodes, federation, validation); err != nil {
		return rulestore.Group{}, err
	}
	return fromYAML(input), nil
}

func validate(group yamlGroup, nodes rulefmt.RuleGroupNode, federation bool, validation model.ValidationScheme) error {
	if group.Name == "" {
		return errors.New("invalid rules configuration: rule group name must not be empty")
	}
	groupError := func(message string) string {
		return fmt.Sprintf("invalid rules configuration: rule group '%s' %s", group.Name, message)
	}
	if len(group.Rules) == 0 {
		return errors.New(groupError("has no rules"))
	}
	var messages []string
	if !federation && len(group.SourceTenants) > 0 {
		messages = append(messages, groupError("is a federated rule group, but rules federation is disabled; please contact your service administrator to have it enabled"))
	}
	if group.EvaluationDelay != nil && group.QueryOffset != nil && *group.EvaluationDelay != *group.QueryOffset {
		messages = append(messages, groupError("has both query_offset and (deprecated) evaluation_delay set, but to different values; please remove the deprecated evaluation_delay and use query_offset instead"))
	}
	if validation != model.UTF8Validation {
		validation = model.LegacyValidation
	}
	promql := parser.NewParser(parser.Options{})
	for i, rule := range group.Rules {
		for _, problem := range rule.Validate(nodes.Rules[i], validation, promql) {
			name := rule.Alert
			if name == "" {
				name = rule.Record
			}
			err := rulefmt.Error{Group: group.Name, Rule: i, RuleName: name, Err: problem}
			messages = append(messages, err.Error())
		}
	}
	if len(messages) == 0 {
		return nil
	}
	return errors.New(strings.Join(messages, ", "))
}

func fromYAML(in yamlGroup) rulestore.Group {
	group := rulestore.Group{
		Name:                          in.Name,
		Interval:                      time.Duration(in.Interval),
		EvaluationDelay:               durationValue(in.EvaluationDelay),
		QueryOffset:                   durationValue(in.QueryOffset),
		Limit:                         int32(in.Limit),
		Labels:                        orderedLabels(in.Labels),
		SourceTenants:                 in.SourceTenants,
		AlignEvaluationTimeOnInterval: in.AlignEvaluationTimeOnInterval,
		Rules:                         make([]rulestore.Rule, 0, len(in.Rules)),
	}
	for _, rule := range in.Rules {
		group.Rules = append(group.Rules, rulestore.Rule{
			Expr:          rule.Expr,
			Record:        rule.Record,
			Alert:         rule.Alert,
			For:           time.Duration(rule.For),
			KeepFiringFor: time.Duration(rule.KeepFiringFor),
			Labels:        orderedLabels(rule.Labels),
			Annotations:   orderedLabels(rule.Annotations),
		})
	}
	return group
}

func toYAML(group rulestore.Group) yamlGroup {
	out := yamlGroup{
		Name:                          group.Name,
		Interval:                      model.Duration(group.Interval),
		EvaluationDelay:               durationPointer(group.EvaluationDelay),
		QueryOffset:                   durationPointer(group.QueryOffset),
		Limit:                         int(group.Limit),
		Rules:                         make([]rulefmt.Rule, 0, len(group.Rules)),
		Labels:                        labelMap(group.Labels),
		SourceTenants:                 group.SourceTenants,
		AlignEvaluationTimeOnInterval: group.AlignEvaluationTimeOnInterval,
	}
	for _, rule := range group.Rules {
		formatted := rulefmt.Rule{
			Expr:          rule.Expr,
			Record:        rule.Record,
			For:           model.Duration(rule.For),
			KeepFiringFor: model.Duration(rule.KeepFiringFor),
			Labels:        labelMap(rule.Labels),
			Annotations:   labelMap(rule.Annotations),
		}
		if rule.Record == "" {
			formatted.Alert = rule.Alert
		}
		out.Rules = append(out.Rules, formatted)
	}
	return out
}

func durationValue(d *model.Duration) time.Duration {
	if d != nil && *d > 0 {
		return time.Duration(*d)
	}
	return 0
}

func durationPointer(d time.Duration) *model.Duration {
	if d > 0 {
		value := model.Duration(d)
		return &value
	}
	return nil
}

func orderedLabels(labels map[string]string) []rulestore.Label {
	if len(labels) == 0 {
		return nil
	}
	out := make([]rulestore.Label, 0, len(labels))
	for name, value := range labels {
		out = append(out, rulestore.Label{Name: name, Value: value})
	}
	slices.SortFunc(out, func(a, b rulestore.Label) int { return strings.Compare(a.Name, b.Name) })
	return out
}

func labelMap(labels []rulestore.Label) map[string]string {
	if len(labels) == 0 {
		return nil
	}
	out := make(map[string]string, len(labels))
	for _, label := range labels {
		out[label.Name] = label.Value
	}
	return out
}
