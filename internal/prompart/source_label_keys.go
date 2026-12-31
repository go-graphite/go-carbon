package prompart

import (
	"encoding/binary"

	"github.com/prometheus/prometheus/model/labels"
)

// Join keys use one length-prefixed raw value per name. An absent value
// uses the empty string, as it does in PromQL's on-label matching.
func appendSourceLabelKey(dst []byte, ls labels.Labels, names []string) []byte {
	for _, name := range names {
		value := ls.Get(name)
		dst = binary.AppendUvarint(dst, uint64(len(value)))
		dst = append(dst, value...)
	}
	return dst
}
