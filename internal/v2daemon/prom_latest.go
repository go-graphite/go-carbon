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
	points           map[string]promLatestPoint
	names            []string
	keys             []string // Append-only series keys in ref order.
	receipts         map[string]map[int64]*promReceiptBucket
	histograms       map[string]*histogramwire.Histogram
	histogramUpdates map[string]*histogramwire.Histogram
	key              []byte

	newTokens []string
	updates   []byte
}

type promLatestPoint struct {
	points.Point
	receipt *promReceiptBucket
	ref     uint64
}

func (l *promLatest) intern(token string) uint64 {
	id := uint64(len(l.names))
	l.tokens[token] = id
	l.names = append(l.names, token)
	return id
}

func (entry promLatestPoint) advance(point points.Point, receipt promReceiptBatch) promLatestPoint {
	entry.Point = point
	receipt.update(&entry)
	return entry
}

func (l *promLatest) setPoint(key []byte, entry promLatestPoint) {
	if entry.ref == 0 {
		l.keys = append(l.keys, string(key))
		entry.ref = uint64(len(l.keys))
	}
	l.points[l.keys[entry.ref-1]] = entry
}

func (l *promLatest) noteActivity(entry promLatestPoint, receipt promReceiptBatch) {
	if entry.ref != 0 && receipt.update(&entry) {
		l.points[l.keys[entry.ref-1]] = entry
	}
}

// A request resolves its receipt bucket once. Series sharing that millisecond
// share the timestamp and count. The sweep of those counts belongs to reads.
type promReceiptBucket struct {
	at    int64
	count int
}

type promReceiptBatch struct {
	current *promReceiptBucket
	buckets map[int64]*promReceiptBucket
}

func (l *promLatest) receiptBatch(tenant string, at int64) promReceiptBatch {
	if at <= 0 {
		return promReceiptBatch{}
	}
	buckets := l.receipts[tenant]
	if buckets == nil {
		if l.receipts == nil {
			l.receipts = make(map[string]map[int64]*promReceiptBucket)
		}
		buckets = make(map[int64]*promReceiptBucket)
		l.receipts[tenant] = buckets
	}
	bucket := buckets[at]
	if bucket == nil {
		bucket = &promReceiptBucket{at: at}
	}
	return promReceiptBatch{current: bucket, buckets: buckets}
}

func (b promReceiptBatch) update(entry *promLatestPoint) bool {
	before := entry.receipt
	if b.current == nil || before != nil && before.at >= b.current.at {
		return false
	}
	if before != nil {
		before.count--
		if before.count == 0 {
			delete(b.buckets, before.at)
		}
	}
	b.current.count++
	entry.receipt = b.current
	return true
}

func (b promReceiptBatch) publish() {
	if b.current != nil && b.current.count != 0 {
		b.buckets[b.current.at] = b.current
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
		l.advanceTyped(key, old.advance(last, promReceiptBatch{}), histogram)
	}
}

// advanceTyped records the already encoded key once for the current seal.
// The asynchronous sealer takes the buffer at a committed group boundary.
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
