package v2daemon

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/rulergen"
	"google.golang.org/protobuf/encoding/protowire"
)

type promRulerGroup struct {
	tenant string
	group  [sha256.Size]byte
}

type promRulerBatch struct {
	tick    int64
	ordinal uint64
}

type promRulerResult struct {
	digest   [sha256.Size]byte
	rejected string
}

func (r promRulerResult) rejection() error {
	if r.rejected == "" {
		return nil
	}
	return errors.New(r.rejected)
}

type promRulerGeneration struct {
	epoch   uint64
	tick    int64
	batches map[promRulerBatch]promRulerResult
}

type promRulerReceipt struct {
	stamp   rulergen.Stamp
	result  promRulerResult
	replay  bool   // an identical batch already admitted by the previous epoch
	invalid error  // distributor validation before durable admission
	tenant  string // the containing journal record supplies the tenant
}

func (p *PrometheusStore) AppendPrometheusRuler(ctx context.Context, tenant string, batch []prom.WriteSeries, arrival time.Time, stamp rulergen.Stamp, digest [sha256.Size]byte, invalid error) (error, error) {
	if !p.rulerEnabled {
		return nil, errors.New("Prometheus ruler generation admission is disabled")
	}
	if !stamp.Valid() {
		return rulergen.ErrStamp, nil
	}
	receipt := &promRulerReceipt{stamp: stamp, result: promRulerResult{digest: digest}, invalid: invalid, tenant: tenant}
	return p.enqueue(ctx, promRequest{tenant: tenant, batch: batch, arrival: arrival.UnixMilli(), now: arrival, rule: true, ruler: receipt})
}

// Split off stamped writes so each has its own durable ordering point. The
// previous write, including any ambiguous S3 receipt, completes before the
// next generation can activate. Ordinary writes can still share a journal group.
func (p *PrometheusStore) commitWithRulerGenerations(writes []promWrite) {
	start := 0
	for i, w := range writes {
		if w.ruler != nil {
			if start != i {
				p.commit(writes[start:i])
			}
			p.commit(writes[i : i+1])
			start = i + 1
		}
	}
	if start != len(writes) {
		p.commit(writes[start:])
	}
}

func (r *promRulerReceipt) group() promRulerGroup {
	return promRulerGroup{r.tenant, r.stamp.Group}
}

func (r *promRulerReceipt) batch() promRulerBatch {
	return promRulerBatch{r.stamp.Tick, r.stamp.Batch}
}

// Return done when this request can be answered without another append. An
// acknowledged retry in the active epoch is safe even after its deadline.
// The deadline of a fresh request is checked here, after it leaves the queue.
func (p *PrometheusStore) checkRulerReceipt(r *promRulerReceipt) (done bool, rejected error) {
	current := p.rulerGenerations[r.group()]
	if current != nil {
		if r.stamp.Epoch < current.epoch {
			return true, rulergen.ErrStale
		}
		if result, ok := current.batches[r.batch()]; ok && (r.stamp.Epoch == current.epoch || r.stamp.Tick == current.tick) {
			if result.digest != r.result.digest {
				return true, rulergen.ErrChanged
			}
			if r.stamp.Epoch == current.epoch {
				return true, result.rejection()
			}
			// A successor can retry a partial tick. Its activation still
			// needs a journal entry, but the prior batch must not be re-applied.
			r.replay, r.result = true, result
		} else if r.stamp.Tick < current.tick {
			return true, rulergen.ErrTick
		}
	}
	now := time.Now()
	if p.rulerNow != nil {
		now = p.rulerNow()
	}
	if !now.Before(time.Unix(0, r.stamp.Expires)) {
		return true, rulergen.ErrExpired
	}
	return false, nil
}

var errPromRulerReceipt = errors.New("invalid Prometheus ruler generation receipt")

// Install only durable receipts, during commit or replay in journal order.
func (p *PrometheusStore) restoreRulerReceipt(tenant string, r *promRulerReceipt) error {
	r.tenant = tenant
	key := r.group()
	current := p.rulerGenerations[key]
	if current != nil && (r.stamp.Epoch < current.epoch || r.stamp.Tick < current.tick) {
		return errPromRulerReceipt
	}
	if current == nil || r.stamp.Epoch > current.epoch {
		next := &promRulerGeneration{epoch: r.stamp.Epoch, batches: make(map[promRulerBatch]promRulerResult)}
		if current != nil && r.stamp.Tick == current.tick {
			for batch, result := range current.batches {
				if batch.tick == current.tick {
					next.batches[batch] = result
				}
			}
			if old, exists := next.batches[r.batch()]; exists && old != r.result {
				return errPromRulerReceipt
			}
		}
		if p.rulerGenerations == nil {
			p.rulerGenerations = make(map[promRulerGroup]*promRulerGeneration)
		}
		p.rulerGenerations[key], current = next, next
	} else if _, exists := current.batches[r.batch()]; exists {
		return errPromRulerReceipt
	}
	current.tick = r.stamp.Tick
	current.batches[r.batch()] = r.result
	return nil
}

// The journal's enclosing tenant and checksum bind the receipt to the accepted
// sample subset. Expiry is only an admission check and is not replayed.
func appendPromRulerReceipt(dst []byte, r *promRulerReceipt) []byte {
	dst = append(dst, r.stamp.Group[:]...)
	dst = protowire.AppendVarint(dst, r.stamp.Epoch)
	dst = protowire.AppendVarint(dst, uint64(r.stamp.Tick))
	dst = protowire.AppendVarint(dst, r.stamp.Batch)
	dst = append(dst, r.result.digest[:]...)
	return protowire.AppendString(dst, r.result.rejected)
}

func decodePromRulerReceipt(data []byte) (*promRulerReceipt, error) {
	r := new(promRulerReceipt)
	if len(data) < sha256.Size {
		return nil, errPromRulerReceipt
	}
	copy(r.stamp.Group[:], data[:sha256.Size])
	data = data[sha256.Size:]
	var values [3]uint64
	for i := range values {
		value, n := protowire.ConsumeVarint(data)
		if n < 0 {
			return nil, errPromRulerReceipt
		}
		values[i], data = value, data[n:]
	}
	r.stamp.Epoch, r.stamp.Tick, r.stamp.Batch = values[0], int64(values[1]), values[2]
	if len(data) < sha256.Size {
		return nil, errPromRulerReceipt
	}
	copy(r.result.digest[:], data[:sha256.Size])
	data = data[sha256.Size:]
	result, n := protowire.ConsumeString(data)
	if n < 0 || n != len(data) || r.stamp.Group == ([sha256.Size]byte{}) || r.stamp.Epoch == 0 || r.stamp.Tick <= 0 {
		return nil, errPromRulerReceipt
	}
	r.result.rejected = result
	return r, nil
}
