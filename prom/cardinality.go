package prom

import "github.com/prometheus/prometheus/model/labels"

// CardinalitySeries is a series identity and optional live-intake state.
type CardinalitySeries struct {
	Labels           labels.Labels `json:"labels"`
	Active           bool          `json:"active,omitempty"`
	HistogramBuckets *int          `json:"histogram_buckets,omitempty"`
	Compacted        bool          `json:"compacted,omitempty"`
}

type CardinalityMode string

const (
	CardinalityInMemory CardinalityMode = "inmemory"
	CardinalityActive   CardinalityMode = "active"
	CardinalityCombined CardinalityMode = "combined"
	CardinalitySealed   CardinalityMode = "sealed"
)
