// Package prom defines the public sealed Prometheus Select contract.
package prom

import (
	"errors"
	"fmt"
	"strconv"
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

// SelectSeries has immutable labels and at most one sample representation.
// XORChunks holds unsigned varint lengths followed by Prometheus XOR chunks.
type SelectSeries struct {
	Labels    labels.Labels
	Samples   []SelectSample
	Packed    *SelectSampleBlock
	XORChunks []byte
}

// SelectSample preserves the decoded TSDB value and its start timestamp.
type SelectSample struct {
	Timestamp      int64
	StartTimestamp int64
	Value          float64
	Histogram      *histogramwire.Histogram
}

// SelectResponse owns its samples and holds immutable labels. The response is
// valid after the request returns and after the reader closes.
type SelectResponse struct {
	Series []SelectSeries
}

// SelectSampleBlock holds zigzag timestamp deltas (starting from zero) and
// little-endian fixed64 float bits. It replaces Samples for packed rows.
type SelectSampleBlock struct {
	TimestampDeltas []byte
	Values          []byte
}

const (
	SelectPath             = "/prom/v1/select"
	SelectCapabilitiesPath = SelectPath + "/capabilities"
	SelectChunksHeader     = "X-Prom-Select-Chunks"     // "xor" accepts v5 float chunks.
	SelectHistogramsHeader = "X-Prom-Select-Histograms" // "1" accepts v3 native histograms.
	SelectSamplesHeader    = "X-Prom-Select-Samples"    // "packed" accepts local packed floats.
)

// SelectCapabilities describes the optional response representations. An older
// peer returns 404 for SelectCapabilitiesPath and supports ordinary v1 Select.
// Local-only capabilities are omitted from the HTTP representation.
type SelectCapabilities struct {
	InProcess        bool `json:"-"`
	PackedFloats     bool `json:"-"`
	NativeHistograms bool `json:"native_histograms"`
	XORChunks        bool `json:"xor_chunks"`
	Zstd             bool `json:"zstd"`
}

// LimitError is the v1 Select protocol's HTTP 400 diagnostic.
type LimitError struct {
	Reason string
	Limit  int64
}

func (e *LimitError) Error() string {
	return "per-tenant limit exceeded: " + e.Reason + " (limit: " + strconv.FormatInt(e.Limit, 10) + ")"
}
