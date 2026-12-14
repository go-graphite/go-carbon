package prom

import (
	"strconv"
	"strings"

	"github.com/go-graphite/go-carbon/points"
)

// WriteSeries owns a canonical series identity and either scalar data or
// typed samples. Created is a legacy RW2 series start, resolved at admission.
type WriteSeries struct {
	Name    string
	Data    []points.Point
	Samples []SelectSample
	Created int64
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
