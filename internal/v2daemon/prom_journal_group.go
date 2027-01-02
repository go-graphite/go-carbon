package v2daemon

import (
	"time"

	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"google.golang.org/protobuf/encoding/protowire"
)

const promImmediateGroupSize = 16

func (p *PrometheusStore) reservePromJournalGroup(writes []promWrite) error {
	// int64 keeps the 2 GiB intake limit representable on 32-bit builds.
	size := int64(inputlog.RequestGroupHeaderBytes)
	for _, w := range writes {
		remaining := prompart.MaxIntakeJournalBytes - size
		charge := p.journalGroupCharge(w.promRequest, remaining)
		if charge > remaining {
			size = prompart.MaxIntakeJournalBytes
			break
		}
		size += charge
	}
	return p.reclaim.ReserveJournalGroup(p.sequence+1, uint64(size))
}

// collectPromWrites runs before admission, outside the accounting lock. A
// request dequeued past the byte boundary becomes the first of the next group.
func (p *PrometheusStore) collectPromWrites(writes []promWrite) ([]promWrite, *promWrite) {
	if p.journalGroupWindow == 0 {
		for len(writes) < promImmediateGroupSize {
			select {
			case w := <-p.writes:
				writes = append(writes, w)
			default:
				return writes, nil
			}
		}
		return writes, nil
	}

	deadline := time.Now().Add(p.journalGroupWindow)
	remaining := int64(p.journalGroupBytes - inputlog.RequestGroupHeaderBytes)
	remaining -= p.journalGroupCharge(writes[0].promRequest, remaining)
	if remaining <= 0 {
		return writes, nil
	}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	for len(writes) < inputlog.MaxRequestGroup && time.Now().Before(deadline) {
		select {
		case <-timer.C:
			return writes, nil
		case <-p.stop:
			return writes, nil
		case w := <-p.writes:
			charge := p.journalGroupCharge(w.promRequest, remaining)
			if charge > remaining {
				return writes, &w
			}
			writes = append(writes, w)
			remaining -= charge
			if remaining == 0 {
				return writes, nil
			}
		}
	}
	return writes, nil
}

// collectPromWriteGroups is the only reader of writes in pipeline mode. The
// unbuffered handoff backpressures collection while one group is committing
// and another has closed. Only the owner admits requests and assigns offsets.
func (p *PrometheusStore) collectPromWriteGroups(groups chan<- []promWrite) {
	defer close(groups)
	var next *promWrite
	for {
		var first promWrite
		if next != nil {
			// The previous group already dequeued this request for sizing,
			// so it must be handed off even on shutdown.
			first = *next
		} else {
			select {
			case <-p.stop:
				return
			default:
			}
			select {
			case <-p.stop:
				return
			case first = <-p.writes:
			}
		}
		var writes []promWrite
		writes, next = p.collectPromWrites(append(make([]promWrite, 0, promImmediateGroupSize), first))
		groups <- writes
	}
}

// Charge a conservative encoded bound before admission can mutate series or
// clock state. Typed and auxiliary writes and oversized scalar requests use
// the ordinary singleton commit path and the journal's object size limit.
func (p *PrometheusStore) journalGroupCharge(req promRequest, budget int64) int64 {
	if budget <= 0 || !req.aux.Empty() || len(req.head) != 0 || req.ruler != nil {
		return budget + 1
	}
	// Reserve tenant and auxiliary head framing, then both copies of a
	// series name (scalar payload and possible sparse head update). Per point,
	// allow 20 bytes for XOR and 10 for a late timestamp. Per-series framing
	// also covers the chunk headers and the late field tag and ordinal.
	raw := int64(len(req.tenant)) + 64
	for _, s := range req.batch {
		if len(s.Samples) != 0 || s.Created != 0 || !s.Late.Empty() {
			return budget + 1
		}
		raw += 2*int64(len(s.Name)) + 64 + 32*int64(len(s.Data))
		if raw > budget {
			return budget + 1
		}
	}
	if raw > budget {
		return budget + 1
	}
	return int64(protowire.SizeBytes(p.encoder.zstd.MaxEncodedSize(int(raw))))
}
