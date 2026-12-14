package v2daemon

import (
	"encoding/binary"
	"strings"

	"github.com/go-graphite/go-carbon/points"
)

// promLatest stores exact identities as sequences of interned wire tokens.
// The canonical name uses '#' exclusively between label pairs. Interning
// the whole first token also preserves the tenant, metric and first pair.
// This keeps repeated label text out of every series' admission entry.
type promLatest struct {
	tokens map[string]uint64
	points map[string]points.Point
	key    []byte
}

func (l *promLatest) encode(name string) []byte {
	key := l.key[:0]
	for token := range strings.SplitSeq(name, "#") {
		id, ok := l.tokens[token]
		if !ok {
			id = uint64(len(l.tokens))
			l.tokens[strings.Clone(token)] = id
		}
		key = binary.AppendUvarint(key, id)
	}
	l.key = key
	return key
}

func (l *promLatest) note(key []byte, last points.Point) {
	if old, ok := l.points[string(key)]; !ok || last.Timestamp > old.Timestamp {
		l.points[string(key)] = last
	}
}
