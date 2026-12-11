package prompart

import (
	"sync/atomic"

	"github.com/prometheus/prometheus/model/labels"
)

type labelResidency struct {
	budget int64
	used   atomic.Int64
}

func (r *labelResidency) reserve(bytes int64) bool {
	for {
		used := r.used.Load()
		if bytes > r.budget-used {
			return false
		}
		if r.used.CompareAndSwap(used, used+bytes) {
			return true
		}
	}
}

// The checked source may be a mapping or scratch reused by the next row.
// Let each Prometheus representation own its output before the source goes
// away. String and deduplicated labels already copy; slice labels opt in.
func handoffLabels(builder *labels.ScratchBuilder, add func(*labels.ScratchBuilder)) labels.Labels {
	builder.Reset()
	builder.SetUnsafeAdd(true)
	add(builder)
	result := builder.Labels()
	builder.Reset()
	builder.SetUnsafeAdd(false)
	return result
}

// Return the file offset of a section in the verified public image.
func imageSectionOffset(sections [imageSections][]byte, section int) int64 {
	offset := int64(indexImageHeader + imageDirectorySize)
	for _, data := range sections[:section] {
		offset += int64(len(data))
	}
	return offset
}
