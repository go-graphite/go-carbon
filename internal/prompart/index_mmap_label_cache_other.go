//go:build slicelabels || dedupelabels

package prompart

// Slice labels are mutable, and deduplicated labels can retain their
// builder's symbol table. Keep the cache limited to owned string labels.
const cacheMappedLabelRows = false
