package v2daemon

import (
	"encoding/binary"
	"math"
	"strings"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/storage"
	"google.golang.org/protobuf/encoding/protowire"
)

// promLatest stores exact identities as sequences of interned wire tokens.
// The canonical name uses '#' exclusively between label pairs. Interning
// the whole first token also preserves the tenant, metric and first pair.
// This keeps repeated label text out of every series' admission entry.
type promLatest struct {
	tokens           map[string]uint64
	points           map[string]promLatestPoint
	names            []string
	nextRef          uint64
	cardinality      *promCardinalityIndex
	histograms       map[string]*histogramwire.Histogram
	histogramUpdates map[string]*histogramwire.Histogram
	key              []byte

	newTokens []string
	updates   []byte
}

type promLatestPoint struct {
	points.Point
	receivedMS int64
	ref        uint64
}

func (l *promLatest) intern(token string) uint64 {
	id := uint64(len(l.names))
	l.tokens[token] = id
	l.names = append(l.names, token)
	return id
}

func (entry promLatestPoint) advance(point points.Point, receivedMS int64) promLatestPoint {
	entry.Point = point
	entry.receivedMS = max(entry.receivedMS, receivedMS)
	return entry
}

func (l *promLatest) setPoint(key []byte, entry promLatestPoint) {
	identity := string(key)
	if entry.ref == 0 {
		l.nextRef++
		entry.ref = l.nextRef
		if l.cardinality != nil {
			l.cardinality.add(identity, storage.SeriesRef(entry.ref), l.names)
		}
	}
	if l.cardinality != nil {
		previous := l.points[identity].receivedMS
		if entry.receivedMS > previous {
			l.cardinality.noteReceipt(key, previous, entry.receivedMS)
		}
	}
	l.points[identity] = entry
}

func (l *promLatest) noteActivity(key []byte, entry promLatestPoint, receivedMS int64) {
	if receivedMS > entry.receivedMS {
		if l.cardinality != nil {
			l.cardinality.noteReceipt(key, entry.receivedMS, receivedMS)
		}
		entry.receivedMS = receivedMS
		l.points[string(key)] = entry
	}
}

func (l *promLatest) encode(name string) []byte {
	key := l.key[:0]
	for token := range strings.SplitSeq(name, "#") {
		id, ok := l.tokens[token]
		if !ok {
			token = strings.Clone(token)
			id = l.intern(token)
			l.newTokens = append(l.newTokens, token)
		}
		key = binary.AppendUvarint(key, id)
	}
	l.key = key
	return key
}

func (l *promLatest) note(key []byte, last points.Point, histogram *histogramwire.Histogram) {
	if old, ok := l.points[string(key)]; !ok || last.Timestamp > old.Timestamp {
		l.advanceTyped(key, old.advance(last, 0), histogram)
	}
}

// advance records the already encoded key once for the current seal. The
// asynchronous sealer takes the buffer at a committed group boundary.
func (l *promLatest) advanceTyped(key []byte, entry promLatestPoint, histogram *histogramwire.Histogram) {
	l.setPoint(key, entry)
	l.updates = protowire.AppendBytes(l.updates, key)
	l.updates = binary.LittleEndian.AppendUint64(l.updates, uint64(entry.Timestamp))
	l.updates = binary.LittleEndian.AppendUint64(l.updates, math.Float64bits(entry.Value))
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
