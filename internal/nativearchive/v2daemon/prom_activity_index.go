package v2daemon

import (
	"encoding/binary"
	"errors"
	"strings"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
)

// Activity and membership use the checkpoint's interned keys. Receipt times
// are process-local and are never restored from a part or journal record.
const defaultPromActivityTimeout = 20 * time.Minute

func activitySeriesName(key string, tokens []string, buf []byte) ([]byte, error) {
	buf = buf[:0]
	for key != "" {
		id, n := binary.Uvarint([]byte(key))
		if n <= 0 || id >= uint64(len(tokens)) {
			return nil, errors.New("invalid Prometheus series identity")
		}
		if len(buf) != 0 {
			buf = append(buf, '#')
		}
		buf = append(buf, tokens[id]...)
		key = key[n:]
	}
	return buf, nil
}

func activityHistogramBuckets(h *histogramwire.Histogram) *int {
	if h == nil {
		return nil
	}
	var n int
	if h.Int != nil {
		n = len(h.Int.PositiveBuckets) + len(h.Int.NegativeBuckets)
	} else {
		n = len(h.Float.PositiveBuckets) + len(h.Float.NegativeBuckets)
	}
	return &n
}

func activityTenantKey(key, prefix string, tokens []string) bool {
	id, n := binary.Uvarint([]byte(key))
	return n > 0 && id < uint64(len(tokens)) && strings.HasPrefix(tokens[id], prefix)
}
