package prompart

import (
	"runtime"
	"sync/atomic"
	"unsafe"

	"github.com/prometheus/prometheus/model/labels"
)

const (
	mappedLabelRowSlots      = 2048
	smallMappedLabelRowSlots = 256
	mappedLabelRowMax        = 1024
	// Charge the slots and a size-class-rounded entry per possible result.
	mappedLabelRowSlotBytes = int64(unsafe.Sizeof(mappedLabelSlot{})) + mappedLabelRowMax + 32
)

type mappedLabelSlot struct {
	recent atomic.Uint32
	labels atomic.Pointer[mappedLabelRow]
}

type mappedLabelRow struct {
	row    int
	labels labels.Labels
}

type labelResidency struct {
	budget int64
	used   atomic.Int64
}

// MappedLabelHeapBudget returns an upper bound for caching decoded labels from
// mapped local indexes. The same cap also pays for anonymous symbol mappings.
func (o ReaderOptions) MappedLabelHeapBudget() int64 {
	if !cacheMappedLabelRows || (runtime.GOOS != "linux" && runtime.GOOS != "darwin") ||
		(o.MmapIndexDir == "" && !o.UseImportedIndexes) {
		return 0
	}
	return o.LabelResidentBytes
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

// Reserve room for a recurring scan of a mapped part. Keep the smaller
// cache when the rest of the resident index leaves little headroom.
func (r *labelResidency) reserveMappedLabelRows(rows int) (slots int, bytes int64) {
	slots = min(rows, mappedLabelRowSlots)
	bytes = int64(slots) * mappedLabelRowSlotBytes
	if r.reserve(bytes) {
		return slots, bytes
	}
	slots = min(rows, smallMappedLabelRowSlots)
	bytes = int64(slots) * mappedLabelRowSlotBytes
	if r.reserve(bytes) {
		return slots, bytes
	}
	return 0, 0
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
