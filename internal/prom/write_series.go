package prom

import (
	"strconv"
	"strings"

	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/labels"
)

// WriteSeries owns a canonical series identity and either scalar data or
// typed samples. Created is a legacy RW2 series start, resolved at admission.
type WriteSeries struct {
	Name    string
	Data    []points.Point
	Samples []SelectSample
	Created int64

	// HeadLabels optionally carries the owned, sorted labels used to
	// construct Name. It is consumed during live scalar head publication.
	HeadLabels WriteLabels

	// Late records the timestamps accepted into the out-of-order head, in
	// arrival order. In-order samples need no additional metadata.
	Late LateSamples
}

// WriteLabels is an immutable label set carried by a write.
type WriteLabels struct {
	labels.Labels
	count int
}

// NewWriteLabels keeps the count from the decoded labels used to construct ls.
func NewWriteLabels(ls labels.Labels, count int) WriteLabels {
	return WriteLabels{Labels: ls, count: count}
}

// LenHint returns zero when the labels have no recorded count.
func (l WriteLabels) LenHint() int { return l.count }

func (l WriteLabels) Equal(other WriteLabels) bool {
	return labels.Equal(l.Labels, other.Labels)
}

// WriteLabelString formats a label set for remote-write validation errors.
func WriteLabelString(ls []Label) string {
	var result strings.Builder
	for _, l := range ls {
		if l.Name == NameLabel {
			result.WriteString(l.Value)
			break
		}
	}
	opened := false
	for _, l := range ls {
		if l.Name == NameLabel {
			continue
		}
		if opened {
			result.WriteString(", ")
		} else {
			result.WriteByte('{')
			opened = true
		}
		result.WriteString(l.Name)
		result.WriteByte('=')
		result.WriteString(strconv.Quote(l.Value))
	}
	if opened {
		result.WriteByte('}')
	}
	return result.String()
}
