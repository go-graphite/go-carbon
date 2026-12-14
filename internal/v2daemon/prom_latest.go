package v2daemon

import (
	"encoding/binary"
	"math"
	"strings"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/points"
	"google.golang.org/protobuf/encoding/protowire"
)

// promLatest stores exact identities as sequences of interned wire tokens.
// The canonical name uses '#' exclusively between label pairs. Interning
// the whole first token also preserves the tenant, metric and first pair.
// This keeps repeated label text out of every series' admission entry.
type promLatest struct {
	tokens           map[string]uint64
	points           map[string]points.Point
	histograms       map[string]*histogramwire.Histogram
	histogramUpdates map[string]*histogramwire.Histogram
	key              []byte

	newTokens []string
	updates   []byte
}

func (l *promLatest) encode(name string) []byte {
	key := l.key[:0]
	for token := range strings.SplitSeq(name, "#") {
		id, ok := l.tokens[token]
		if !ok {
			id = uint64(len(l.tokens))
			token = strings.Clone(token)
			l.tokens[token] = id
			l.newTokens = append(l.newTokens, token)
		}
		key = binary.AppendUvarint(key, id)
	}
	l.key = key
	return key
}

func (l *promLatest) note(key []byte, last points.Point, histogram *histogramwire.Histogram) {
	if old, ok := l.points[string(key)]; !ok || last.Timestamp > old.Timestamp {
		l.advanceTyped(key, last, histogram)
	}
}

// advance records the already encoded key once for the current seal. The
// asynchronous sealer takes the buffer at a committed group boundary.
func (l *promLatest) advance(key []byte, point points.Point) {
	l.points[string(key)] = point
	l.updates = protowire.AppendBytes(l.updates, key)
	l.updates = binary.LittleEndian.AppendUint64(l.updates, uint64(point.Timestamp))
	l.updates = binary.LittleEndian.AppendUint64(l.updates, math.Float64bits(point.Value))
}

func (l *promLatest) advanceTyped(key []byte, point points.Point, histogram *histogramwire.Histogram) {
	l.advance(key, point)
	l.setHistogram(key, histogram, true)
}

func (l *promLatest) setHistogram(key []byte, histogram *histogramwire.Histogram, checkpoint bool) {
	if histogram == nil {
		if l.histograms[string(key)] == nil {
			return
		}
		delete(l.histograms, string(key))
	} else {
		if l.histograms == nil {
			l.histograms = make(map[string]*histogramwire.Histogram)
		}
		l.histograms[string(key)] = histogram
	}
	if checkpoint {
		if l.histogramUpdates == nil {
			l.histogramUpdates = make(map[string]*histogramwire.Histogram)
		}
		l.histogramUpdates[string(key)] = histogram
	}
}
