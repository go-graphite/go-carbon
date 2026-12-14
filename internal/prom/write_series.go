package prom

import (
	"strconv"
	"strings"

	"github.com/go-graphite/go-carbon/points"
)

// FloatSeries holds an owned canonical series identity and ordered write data.
type FloatSeries struct {
	Name string
	Data []points.Point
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
