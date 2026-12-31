// Package prom defines the public sealed Prometheus Select contract.
package prom

import (
	"errors"
	"fmt"
	"strconv"
	"unicode/utf8"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

var ErrInvalidSelect = errors.New("invalid raw select")

// MaxSelectFrame is the largest supported series payload.
const MaxSelectFrame = 256 << 20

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

	// KeepSourceSeries retains labels of selected chunks with no decoded samples.
	// The Select HTTP handler sets it from the negotiated metadata header.
	KeepSourceSeries bool

	// Mode opts into a windowed Select. With zero Mode the request is a
	// legacy raw Select. All times and durations are in milliseconds.
	Mode               uint32
	Step, Range        int64
	Lookback           int64
	EvalStart, EvalEnd int64
	Func               string

	// RangeRateInfo lets the caller place possible-non-counter annotations.
	// Use it only with a rate or increase offer and an explicit name matcher.
	RangeRateInfo bool

	// Aggregate and join hints are optional. A response acknowledges only
	// the operation it applied.
	Aggregate       AggregateRequest
	JoinLabels      []string
	JoinKeys        []string
	JoinSeriesLimit uint32
	JoinPeer        bool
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

	// Encoded is an owned in-process history row. It is never a wire representation.
	Encoded storage.Series

	// RangeOrder is present only for grouped range results. Each pair is
	// the one-based last contributing input row ordinal and its run length.
	RangeOrder []uint32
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
	// ChunkSeries is non-nil when the source chunk offer was accepted, even
	// when there are no matches. An accepted response uses only ChunkSeries.
	ChunkSeries []SelectChunkSeries

	Series    []SelectSeries
	Range     *RangeResult
	Aggregate *AggregateResult
	Join      SelectJoinStats
}

// SelectSampleBlock holds zigzag timestamp deltas (starting from zero) and
// little-endian fixed64 float bits. It replaces Samples for packed rows.
type SelectSampleBlock struct {
	TimestampDeltas []byte
	Values          []byte
}

const (
	SelectPath                     = "/prom/v1/select"
	SelectCapabilitiesPath         = SelectPath + "/capabilities"
	SelectChunkBytesHeader         = "X-Prom-Select-Chunk-Bytes" // positive request cap and response count
	SelectChunksHeader             = "X-Prom-Select-Chunks"      // Offer an optional chunk representation.
	SelectXORSourceSeriesMode      = "xor-source-series"         // Echoed on v5 responses retaining source-series metadata.
	SelectSourceChunksMode         = "source"                    // Echoed only when source chunks were selected.
	SelectHistogramsHeader         = "X-Prom-Select-Histograms"  // "1" accepts v3 native histograms.
	SelectAggregateHeader          = "X-Prom-Select-Aggregate"
	SelectAggregateCountsHeader    = "X-Prom-Select-Aggregate-Counts"
	SelectAggregateMode            = "2"
	SelectRangePushdownMode        = "3"
	SelectMetadataHeader           = "X-Prom-Select-Metadata" // "chunks" keeps source-series metadata.
	SelectRemoteReadHeader         = "X-Prom-Select-Remote-Read"
	SelectDemandCapabilitiesHeader = "X-Prom-Select-Capabilities"
	SelectSourceSeriesCapability   = "source-series"
	SelectRangePushdownCapability  = "range-pushdown"
	SelectRangeGroupsCapability    = "range-groups"
	SelectRangeRateInfoCapability  = "range-rate-info"
	SelectRangePublicKeyHeader     = "X-Prom-Select-Range-Public-Key"
	SelectRangeRateInfoHeader      = "X-Prom-Select-Range-Rate-Info"
	SelectJoinPeerHeader           = "X-Prom-Join-Peer"
	SelectJoinMatchedHeader        = "X-Prom-Join-Matched-Tuples"
	SelectJoinSourceSamplesHeader  = "X-Prom-Join-Source-Samples"
	SelectJoinSkippedHeader        = "X-Prom-Join-Skipped-Series"
	SelectRangeSignatureHeader     = "X-Prom-Select-Range-Signature"
	SelectSamplesHeader            = "X-Prom-Select-Samples" // "packed" accepts local packed floats.
	SelectHistoryChunksMode        = "history-chunks"        // Offers owned iterators to an in-process caller.
)

// SelectCapabilities describes the optional response representations. An older
// peer returns 404 for SelectCapabilitiesPath and supports ordinary v1 Select.
// Local-only capabilities are omitted from the HTTP representation.
type SelectCapabilities struct {
	InProcess        bool   `json:"-"`
	PackedFloats     bool   `json:"-"`
	NativeHistograms bool   `json:"native_histograms"`
	XORChunks        bool   `json:"xor_chunks"`
	Zstd             bool   `json:"zstd"`
	AggregateDemand  bool   `json:"aggregate_demand,omitempty"`
	JoinKeyDemand    bool   `json:"join_key_demand,omitempty"`
	ReadWindows      bool   `json:"read_windows"`
	RangePushdown    bool   `json:"range_pushdown"`
	RangeGroups      bool   `json:"range_groups"`
	RangeRateInfo    bool   `json:"range_rate_info,omitempty"`
	RangePublicKey   string `json:"range_public_key,omitempty"` // Hex-encoded Ed25519 public key.
}

// LimitError is the v1 Select protocol's HTTP 400 diagnostic.
type LimitError struct {
	Reason string
	Limit  int64
}

func (e *LimitError) Error() string {
	return "per-tenant limit exceeded: " + e.Reason + " (limit: " + strconv.FormatInt(e.Limit, 10) + ")"
}
