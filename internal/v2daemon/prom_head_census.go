package v2daemon

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"strings"
	"sync/atomic"

	"github.com/go-graphite/go-carbon/internal/prom"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	promCensusBlockMS = 2 * promHeadHalfBlockMS
	promCensusSpanMS  = 3 * promHeadHalfBlockMS
)

type promHeadSeriesKind byte

const (
	promHeadOrdinary promHeadSeriesKind = iota
	promHeadEmpty
	promHeadLate
	promHeadOrderedOnly
	promHeadCompacted
)

// Most series need only the timestamp already in latest.points. Exceptions
// carry the last in-order timestamp when a newer sample was accepted out of
// order, or represent a series with no in-order samples.
type promHeadSeries struct {
	kind    promHeadSeriesKind
	ordered int64
	latest  int64
}

type promHeadCensus struct {
	recorded   bool
	minimum    int64
	resident   atomic.Int64
	floor      int64
	exceptions map[string]promHeadSeries
}

func (p *PrometheusStore) headCensus(tenant string) *promHeadCensus {
	if head := p.heads[tenant]; head != nil {
		return head
	}
	head := &promHeadCensus{minimum: math.MaxInt64, floor: math.MinInt64}
	if maximum, ok := p.tenantMax[tenant]; ok {
		// Pre-census journals only tracked the high-water mark. Seed the
		// first live census from the retained series in their checkpoint.
		head.floor = promLegacyHeadFloor(maximum)
		prefix := promTenantPrefix(tenant)
		for key, point := range p.latest.points {
			if point.Timestamp >= head.floor && activityTenantKey(key, prefix, p.latest.names) {
				head.minimum = min(head.minimum, point.Timestamp)
			}
		}
	}
	p.heads[tenant] = head
	return head
}

func promLegacyHeadFloor(maximum int64) int64 {
	floor := promSubtract(maximum, promCensusSpanMS)
	if floor < 0 {
		return floor
	}
	return floor - floor%promCensusBlockMS
}

func (p *PrometheusStore) promHeadFloor(tenant string) int64 {
	if head := p.heads[tenant]; head != nil {
		return head.floor
	}
	if maximum, ok := p.tenantMax[tenant]; ok {
		return promLegacyHeadFloor(maximum)
	}
	return math.MinInt64
}

func (h *promHeadCensus) contains(key []byte, timestamp int64, found bool) bool {
	return h.exceptions[string(key)].contains(h.floor, timestamp, found)
}

func (state promHeadSeries) contains(floor, timestamp int64, found bool) bool {
	switch state.kind {
	case promHeadEmpty, promHeadLate:
		return true
	case promHeadOrderedOnly:
		return state.ordered >= floor
	case promHeadCompacted:
		return false
	default:
		return found && timestamp >= floor
	}
}

func (p *PrometheusStore) promHeadContains(tenant, key string, timestamp int64) bool {
	if head := p.heads[tenant]; head != nil {
		return head.exceptions[key].contains(head.floor, timestamp, true)
	}
	return timestamp >= p.promHeadFloor(tenant)
}

// Empty series have an identity but may never have advanced latest.points.
func (p *PrometheusStore) visitEmptyPromHead(tenant string, visit func(string)) int {
	head := p.heads[tenant]
	if head == nil {
		return 0
	}
	count := 0
	for key, state := range head.exceptions {
		if state.kind != promHeadEmpty {
			continue
		}
		if _, found := p.latest.points[key]; found {
			continue
		}
		count++
		if visit != nil {
			visit(key)
		}
	}
	return count
}

// Head cuts and recovery invalidate the cached count. The first totals
// read recounts the committed view and later admissions add to that count.
func (h *promHeadCensus) invalidateResident() {
	h.resident.Store(-1)
}

func (p *PrometheusStore) promHeadResident(ctx context.Context, tenant string, postings *promCardinalityTenant) (int, error) {
	head := p.heads[tenant]
	if head == nil {
		return 0, ctx.Err()
	}
	if count := head.resident.Load(); count >= 0 {
		return int(count), ctx.Err()
	}
	total := p.visitEmptyPromHead(tenant, nil)
	if postings != nil {
		for _, ref := range postings.all {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			key := p.latest.keys[ref-1]
			if head.contains([]byte(key), p.latest.points[key].Timestamp, true) {
				total++
			}
		}
	} else {
		// Stats can use the census without building the selector index.
		prefix := promTenantPrefix(tenant)
		for key, point := range p.latest.points {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			if activityTenantKey(key, prefix, p.latest.names) && head.contains([]byte(key), point.Timestamp, true) {
				total++
			}
		}
	}
	head.resident.Store(int64(total))
	return total, ctx.Err()
}

func (h *promHeadCensus) set(key string, state promHeadSeries) {
	if state.kind == promHeadOrdinary {
		delete(h.exceptions, key)
		return
	}
	if h.exceptions == nil {
		h.exceptions = make(map[string]promHeadSeries)
	}
	h.exceptions[key] = state
}

func (h *promHeadCensus) compact(floor int64) {
	h.floor = floor
	for key, state := range h.exceptions {
		switch {
		case state.kind == promHeadEmpty || state.latest < floor:
			delete(h.exceptions, key)
		case state.ordered >= floor && state.kind != promHeadCompacted:
			state.kind = promHeadOrderedOnly
			h.exceptions[key] = state
		default:
			state.kind = promHeadCompacted
			h.exceptions[key] = state
		}
	}
}

type promHeadAppend struct {
	first int64
	empty bool
}

func newPromHeadAppend() promHeadAppend {
	return promHeadAppend{first: math.MaxInt64}
}

// Changes to sparse exceptions travel with the accepted request, including an empty
// series created by the TSDB before rejecting a sample past the OOO window.
func (h *promHeadCensus) update(raw *[]byte, key []byte, name string, sample promHeadAppend, previous, latest int64, hadPoint, wrote bool) {
	if sample.first != math.MaxInt64 && len(h.exceptions) == 0 {
		h.minimum = min(h.minimum, sample.first)
		if (!hadPoint || previous < h.floor) && (wrote || sample.empty) && h.resident.Load() >= 0 {
			h.resident.Add(1)
		}
		return
	}
	old := h.exceptions[string(key)]
	present := old.contains(h.floor, previous, hadPoint)
	state := old
	switch {
	case sample.first != math.MaxInt64:
		h.minimum = min(h.minimum, sample.first)
		state = promHeadSeries{}
	case wrote && (!present || old.kind == promHeadEmpty || latest > previous):
		ordered := int64(math.MinInt64)
		switch {
		case old.kind == promHeadLate || old.kind == promHeadOrderedOnly:
			ordered = old.ordered
		case present && old.kind == promHeadOrdinary:
			ordered = previous
		}
		state = promHeadSeries{kind: promHeadLate, ordered: ordered, latest: latest}
	case sample.empty && !present:
		state = promHeadSeries{kind: promHeadEmpty}
	}
	if state != old {
		h.set(string(key), state)
		*raw = protowire.AppendString(*raw, name)
		*raw = append(*raw, byte(state.kind))
		*raw = binary.LittleEndian.AppendUint64(*raw, uint64(state.ordered))
		*raw = binary.LittleEndian.AppendUint64(*raw, uint64(state.latest))
	}
	if !present && (wrote || sample.empty) && h.resident.Load() >= 0 {
		h.resident.Add(1)
	}
}

// A regular two-hour head cut is eligible only once the in-order span
// exceeds three hours. The cut ends at the next aligned block boundary. A
// large jump can qualify several successive cuts before the span is small
// enough again.
func (p *PrometheusStore) finishPromHead(req *promRequest, head *promHeadCensus, previousMin, previousFloor, maximum int64, changes []byte) {
	if oldest := promSubtract(maximum, promCensusSpanMS); oldest > head.minimum {
		floor := oldest - oldest%promCensusBlockMS
		if floor < oldest {
			floor += promCensusBlockMS
		}
		head.minimum = floor
		head.compact(floor)
		head.invalidateResident()
	}
	if head.recorded && head.minimum == previousMin && head.floor == previousFloor && len(changes) == 0 {
		return
	}
	head.recorded = true
	req.head = binary.LittleEndian.AppendUint64(nil, uint64(head.minimum))
	req.head = binary.LittleEndian.AppendUint64(req.head, uint64(head.floor))
	req.head = append(req.head, changes...)
}

func (p *PrometheusStore) restorePromHead(tenant string, raw []byte) error {
	if len(raw) < 16 {
		return errPromHeadJournal
	}
	minimum := int64(binary.LittleEndian.Uint64(raw))
	floor := int64(binary.LittleEndian.Uint64(raw[8:]))
	raw = raw[16:]
	head := p.heads[tenant]
	if head == nil {
		head = &promHeadCensus{floor: math.MinInt64}
		p.heads[tenant] = head
	}
	if floor < head.floor || minimum < floor {
		return errPromHeadJournal
	}
	for len(raw) != 0 {
		name, n := protowire.ConsumeString(raw)
		if n < 0 || len(raw)-n < 17 || !strings.HasPrefix(name, promTenantPrefix(tenant)) {
			return errPromHeadJournal
		}
		org, _, err := prom.Parse(name)
		if err != nil || org != tenant {
			return errPromHeadJournal
		}
		raw = raw[n:]
		kind := promHeadSeriesKind(raw[0])
		if kind > promHeadLate {
			return errPromHeadJournal
		}
		state := promHeadSeries{kind: kind, ordered: int64(binary.LittleEndian.Uint64(raw[1:])), latest: int64(binary.LittleEndian.Uint64(raw[9:]))}
		head.set(string(p.latest.encode(name)), state)
		raw = raw[17:]
	}
	if floor > head.floor {
		head.compact(floor)
	}
	head.minimum = minimum
	head.recorded = true
	return nil
}

var errPromHeadJournal = errors.New("invalid Prometheus head census record")
