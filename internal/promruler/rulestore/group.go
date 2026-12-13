// Package rulestore reads and writes the Mimir 3.0.1 ruler bucket format.
package rulestore

import (
	"bytes"
	"time"
)

// Group is the stored rule configuration. User and Namespace are also part of
// the object key. Labels, rules and source tenants retain their wire order.
type Group struct {
	Name, Namespace, User string
	Interval              time.Duration
	Rules                 []Rule
	// Options are serialized protobuf Any messages, passed through opaquely.
	Options                       [][]byte
	SourceTenants                 []string
	EvaluationDelay, QueryOffset  time.Duration
	AlignEvaluationTimeOnInterval bool
	Labels                        []Label
	Limit                         int32

	wire      wireExtras
	original  []byte
	canonical []byte
}

// EffectiveOffset resolves the stored query offset and its legacy spelling.
// An unset offset inherits the tenant's configured default.
func (g Group) EffectiveOffset(fallback time.Duration) time.Duration {
	if g.QueryOffset > 0 {
		return g.QueryOffset
	}
	if g.EvaluationDelay > 0 {
		return g.EvaluationDelay
	}
	return fallback
}

type Rule struct {
	Expr, Record, Alert string
	For, KeepFiringFor  time.Duration
	Labels, Annotations []Label

	wire wireExtras
}

type Label struct {
	Name, Value string

	unknown []byte
}

// PreserveExtensions carries forward data outside the YAML API's vocabulary
// during a replacement. Surviving rules and labels are matched by identity in
// occurrence order, so reordering or editing their values retains extensions.
func (g *Group) PreserveExtensions(previous Group) {
	g.Options = make([][]byte, len(previous.Options))
	for i, option := range previous.Options {
		g.Options[i] = bytes.Clone(option)
	}
	g.wire = previous.wire
	preserveLabels(g.Labels, previous.Labels)

	type identity struct{ record, alert string }
	byName := make(map[identity][]Rule)
	for _, rule := range previous.Rules {
		key := identity{rule.Record, rule.Alert}
		byName[key] = append(byName[key], rule)
	}
	for i := range g.Rules {
		rule := &g.Rules[i]
		key := identity{rule.Record, rule.Alert}
		if matches := byName[key]; len(matches) > 0 {
			old := matches[0]
			rule.wire = old.wire
			preserveLabels(rule.Labels, old.Labels)
			preserveLabels(rule.Annotations, old.Annotations)
			byName[key] = matches[1:]
		}
	}
}

func preserveLabels(next, previous []Label) {
	byName := make(map[string][][]byte)
	for _, label := range previous {
		byName[label.Name] = append(byName[label.Name], label.unknown)
	}
	for i := range next {
		name := next[i].Name
		if matches := byName[name]; len(matches) > 0 {
			next[i].unknown = matches[0]
			byName[name] = matches[1:]
		}
	}
}
