package prom

import (
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/prometheus/prometheus/model/labels"
)

var ErrInvalidSelect = errors.New("invalid raw select")

type Matcher struct{ Name, Value, Type string }

func (m Matcher) Compile() (*labels.Matcher, error) {
	var typ labels.MatchType
	switch m.Type {
	case "=":
		typ = labels.MatchEqual
	case "!=":
		typ = labels.MatchNotEqual
	case "=~":
		typ = labels.MatchRegexp
	case "!~":
		typ = labels.MatchNotRegexp
	default:
		return nil, errors.New("invalid matcher operator")
	}
	if m.Name == "" || !utf8.ValidString(m.Name) || !utf8.ValidString(m.Value) {
		return nil, errors.New("invalid matcher name or value")
	}
	return labels.NewMatcher(typ, m.Name, m.Value)
}

// SelectRequest asks for samples or discovery data within inclusive millisecond bounds.
type SelectRequest struct {
	Tenant     string
	Matchers   []Matcher
	Start, End int64
	LabelsOnly bool
	Label      string
}

func (r SelectRequest) CompileMatchers() ([]*labels.Matcher, error) {
	matchers := make([]*labels.Matcher, 0, len(r.Matchers))
	for _, m := range r.Matchers {
		matcher, err := m.Compile()
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidSelect, err)
		}
		matchers = append(matchers, matcher)
	}
	return matchers, nil
}

type SelectSeries struct {
	Labels  labels.Labels
	Samples []SelectSample
}

// SelectSample preserves the decoded TSDB value and its start timestamp.
type SelectSample struct {
	Timestamp      int64
	StartTimestamp int64
	Value          float64
	Histogram      *histogramwire.Histogram
}
