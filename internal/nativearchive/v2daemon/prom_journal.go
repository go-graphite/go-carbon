package v2daemon

import (
	"errors"
	"math"
	"slices"
	"unicode/utf8"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/klauspost/compress/zstd"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"google.golang.org/protobuf/encoding/protowire"
)

// Prometheus request payloads use the donor's compressed typed journal format.
// A float entry is a canonical identity followed by an ordered run of XOR chunks.
const (
	promJournalFloat     byte = 1
	promJournalTyped     byte = 2
	promJournalAuxiliary byte = 3
	// This private auxiliary field is skipped by older journal readers.
	promJournalHead      protowire.Number = 1000
	promJournalRuler     protowire.Number = 1002
	promJournalChunkRows                  = math.MaxUint16
)

type promJournalEncoder struct {
	zstd  *zstd.Encoder
	raw   []byte
	spare []byte
}

const (
	promJournalSpeculativeEncoders  = 4
	promJournalSpeculativeRawLimit  = 2 << 20
	promJournalSpeculativeMinSeries = 128
)

func newPromJournalZstd() (*zstd.Encoder, error) {
	return zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest))
}

// Speculate on wide scalar requests. The size estimate bounds the scratch
// buffer using 20 bytes per XOR point and 32 bytes per series for framing.
// Narrow requests amortize labels over many points and can take the late path.
func (req promRequest) speculativeJournalSize() int {
	if len(req.batch) < promJournalSpeculativeMinSeries || !req.aux.Empty() || len(req.head) != 0 || req.rule || req.ruler != nil || req.otlp {
		return 0
	}
	if len(req.tenant) > promJournalSpeculativeRawLimit-10 {
		return 0
	}
	remaining := promJournalSpeculativeRawLimit - protowire.SizeBytes(len(req.tenant))
	for _, series := range req.batch {
		if len(series.Samples) != 0 || series.Created != 0 || !series.Late.Empty() ||
			len(series.Data) == 0 || len(series.Name) > remaining-32 {
			return 0
		}
		remaining -= len(series.Name) + 32
		if len(series.Data) > remaining/20 {
			return 0
		}
		remaining -= 20 * len(series.Data)
	}
	return promJournalSpeculativeRawLimit - remaining
}

type promJournalSpeculation struct {
	done    chan struct{}
	payload []byte
}

func (enc *promJournalEncoder) speculate(req promRequest, size int) *promJournalSpeculation {
	if cap(enc.raw) < size {
		enc.raw = make([]byte, 0, size)
	}
	// Snapshot the canonical bytes before admission can compact the sample
	// slices in place. Compression then reads only the encoder's buffer.
	raw, err := enc.encodeRaw(req)
	if err != nil {
		// The owner decides whether the admitted request needs encoding and
		// reports an encoder error if it does.
		return nil
	}
	result := &promJournalSpeculation{done: make(chan struct{})}
	go func() {
		result.payload = enc.zstd.EncodeAll(raw, nil)
		close(result.done)
	}()
	return result
}

// promJournalCompression overlaps one admitted request's Zstd encoding
// with the owner's next request. Only the owner assigns payload positions.
type promJournalCompression struct {
	done    chan []byte
	pending int // One-based payload index. Zero means no compression is running.
}

func (c *promJournalCompression) finish(payloads [][]byte) {
	if c.pending != 0 {
		payloads[c.pending-1] = <-c.done
		c.pending = 0
	}
}

func (enc *promJournalEncoder) appendAdmitted(payloads [][]byte, w promWrite, req promRequest, compression *promJournalCompression) ([][]byte, error) {
	if w.speculative != nil && req.unchangedScalarJournal(w.promRequest) {
		<-w.speculative.done
		return append(payloads, w.speculative.payload), nil
	}
	if compression == nil {
		payload, err := enc.encode(req)
		if err != nil {
			return payloads, err
		}
		return append(payloads, payload), nil
	}

	raw, err := enc.encodeRaw(req)
	if err != nil {
		return payloads, err
	}
	compression.finish(payloads)
	if compression.done == nil {
		compression.done = make(chan []byte, 1)
	}

	// The worker reads only raw. Frame the next request in the other buffer
	// and reclaim this one after receiving the compressed payload.
	enc.raw, enc.spare = enc.spare, raw
	done := compression.done
	go func() { done <- enc.zstd.EncodeAll(raw, nil) }()
	compression.pending = len(payloads) + 1
	return append(payloads, nil), nil
}

func (req promRequest) unchangedScalarJournal(submitted promRequest) bool {
	if len(req.head) != 0 || len(req.batch) != len(submitted.batch) {
		return false
	}
	// Admission preserves the submitted order of series. With no created
	// samples it can only remove points, and only sorts surviving points
	// when they include late arrivals. Tenant, names and arrival are copied.
	// The submit path excludes auxiliary data and ruler receipts.
	for i, series := range req.batch {
		if len(series.Data) != len(submitted.batch[i].Data) || !series.Late.Empty() {
			return false
		}
	}
	return true
}

func (enc *promJournalEncoder) encode(req promRequest) ([]byte, error) {
	raw, err := enc.encodeRaw(req)
	if err != nil {
		return nil, err
	}
	return enc.zstd.EncodeAll(raw, nil), nil
}

func (enc *promJournalEncoder) encodeRaw(req promRequest) ([]byte, error) {
	tenant := req.tenant
	if tenant == "" || !utf8.ValidString(tenant) {
		return nil, errors.New("Prometheus tenant must be nonempty UTF-8")
	}
	raw := protowire.AppendString(enc.raw[:0], tenant)
	var chunk chunkenc.XORChunk
	var scratch [512]byte
	var late, scratchLate []byte
	for ordinal, series := range req.batch {
		if !series.Late.Empty() {
			scratchLate = protowire.AppendVarint(scratchLate[:0], uint64(ordinal))
			for t := range series.Late.Timestamps() {
				scratchLate = protowire.AppendVarint(scratchLate, protowire.EncodeZigZag(t))
			}
			late = protowire.AppendBytes(protowire.AppendTag(late, promJournalLateField, protowire.BytesType), scratchLate)
		}
		if len(series.Samples) != 0 {
			var err error
			raw, err = appendJournalTyped(raw, series)
			if err != nil {
				return nil, err
			}
			continue
		}
		raw = protowire.AppendString(append(raw, promJournalFloat), series.Name)
		raw = protowire.AppendVarint(raw, uint64(len(series.Data)))
		for data := range slices.Chunk(series.Data, promJournalChunkRows) {
			clear(scratch[:2])
			chunk.Reset(scratch[:2])
			app, err := chunk.Appender()
			if err != nil {
				return nil, err
			}
			for _, point := range data {
				app.Append(0, point.Timestamp, point.Value)
			}
			raw = protowire.AppendBytes(raw, chunk.Bytes())
		}
	}
	if len(late) != 0 || !req.aux.Empty() || len(req.head) != 0 || req.ruler != nil {
		raw = appendPromJournalAuxiliary(raw, req)
		raw = append(raw, late...)
	}
	enc.raw = raw
	return raw, nil
}

func appendPromJournalAuxiliary(raw []byte, req promRequest) []byte {
	raw = protowire.AppendVarint(append(raw, promJournalAuxiliary), uint64(req.arrival))
	if len(req.head) != 0 {
		raw = protowire.AppendTag(raw, promJournalHead, protowire.BytesType)
		raw = protowire.AppendBytes(raw, req.head)
	}
	if req.ruler != nil {
		raw = protowire.AppendTag(raw, promJournalRuler, protowire.BytesType)
		raw = protowire.AppendBytes(raw, appendPromRulerReceipt(nil, req.ruler))
	}
	return publicprom.AppendAuxiliary(raw, req.aux)
}

// promJournalReplay reuses the validation and XOR iterator scratch across
// records. Sealed records need the last point per series for admission, while
// the unsealed tail also needs the full runs for read visibility.
type promJournalReplay struct {
	labels []prom.Label
	chunk  chunkenc.XORChunk
	iter   chunkenc.Iterator
	late   map[int]prom.LateSamples
	ruler  func(string, *promRulerReceipt) error
}

func (r *promJournalReplay) visit(raw []byte, unsealed bool, visit func(string, prom.WriteSeries, points.Point, *histogramwire.Histogram), aux func(string, publicprom.AuxiliaryBatch, int64), head func(string, []byte) error) error {
	clear(r.late)
	tenant, n := protowire.ConsumeString(raw)
	if n < 0 || tenant == "" || !utf8.ValidString(tenant) {
		return errors.New("invalid Prometheus input tenant")
	}
	raw = raw[n:]
	if len(raw) == 0 {
		return errors.New("empty Prometheus input request")
	}
	for len(raw) != 0 {
		kind := raw[0]
		if kind == promJournalAuxiliary {
			arrival, n := protowire.ConsumeVarint(raw[1:])
			if n < 0 {
				return protowire.ParseError(n)
			}
			raw = raw[1+n:]
			if num, typ, size := protowire.ConsumeTag(raw); num == promJournalHead {
				if size < 0 || typ != protowire.BytesType {
					return errPromHeadJournal
				}
				data, length := protowire.ConsumeBytes(raw[size:])
				if length < 0 {
					return protowire.ParseError(length)
				}
				if err := head(tenant, data); err != nil {
					return err
				}
				raw = raw[size+length:]
			}
			if num, typ, size := protowire.ConsumeTag(raw); num == promJournalRuler {
				if size < 0 || typ != protowire.BytesType || r.ruler == nil {
					return errPromRulerReceipt
				}
				data, length := protowire.ConsumeBytes(raw[size:])
				if length < 0 {
					return protowire.ParseError(length)
				}
				receipt, err := decodePromRulerReceipt(data)
				if err != nil {
					return err
				}
				if err := r.ruler(tenant, receipt); err != nil {
					return err
				}
				raw = raw[size+length:]
			}
			batch, err := publicprom.DecodeAuxiliary(raw)
			if err != nil {
				return err
			}
			if !batch.Empty() {
				aux(tenant, batch, int64(arrival))
			}
			if unsealed {
				return r.readLate(raw)
			}
			return nil
		}
		name, n := protowire.ConsumeString(raw[1:])
		if n < 0 {
			return protowire.ParseError(n)
		}
		raw = raw[1+n:]
		if kind != promJournalFloat && kind != promJournalTyped {
			return errors.New("unknown Prometheus journal series encoding")
		}
		org, ls, err := prom.ParseInto(name, r.labels)
		if err != nil || org != tenant {
			return errors.New("invalid Prometheus journal series identity")
		}
		r.labels = ls
		count, n := protowire.ConsumeVarint(raw)
		if n < 0 || count == 0 {
			return errors.New("invalid Prometheus journal sample count")
		}
		raw = raw[n:]
		if kind == promJournalTyped {
			samples, last, tail, err := readJournalTyped(raw, count, unsealed)
			if err != nil {
				return err
			}
			if visit != nil {
				visit(tenant, prom.WriteSeries{Name: name, Samples: samples}, points.Point{Timestamp: last.Timestamp, Value: last.Value}, last.Histogram)
			}
			raw = tail
			continue
		}
		if visit == nil {
			for range (count-1)/promJournalChunkRows + 1 {
				_, n := protowire.ConsumeBytes(raw)
				if n < 0 {
					return protowire.ParseError(n)
				}
				raw = raw[n:]
			}
			continue
		}
		var data []points.Point
		var last points.Point
		var seen bool
		for count > 0 {
			b, n := protowire.ConsumeBytes(raw)
			if n < 0 || len(b) < 2 {
				return errors.New("invalid Prometheus journal XOR chunk")
			}
			raw = raw[n:]
			r.chunk.Reset(b)
			size := min(count, math.MaxUint16)
			if uint64(r.chunk.NumSamples()) != size {
				return errors.New("invalid Prometheus journal XOR sample count")
			}
			if unsealed {
				data = slices.Grow(data, int(size))
			}
			r.iter = r.chunk.Iterator(r.iter)
			for r.iter.Next() == chunkenc.ValFloat {
				ts, value := r.iter.At()
				if seen && ts <= last.Timestamp {
					return errors.New("unordered Prometheus journal samples")
				}
				last, seen = points.Point{Timestamp: ts, Value: value}, true
				if unsealed {
					data = append(data, last)
				}
			}
			if err := r.iter.Err(); err != nil {
				return err
			}
			count -= size
		}
		visit(tenant, prom.WriteSeries{Name: name, Data: data}, last, nil)
	}
	return nil
}

func appendJournalTyped(raw []byte, series prom.WriteSeries) ([]byte, error) {
	raw = protowire.AppendString(append(raw, promJournalTyped), series.Name)
	raw = protowire.AppendVarint(raw, uint64(len(series.Samples)))
	for _, s := range series.Samples {
		if s.Histogram == nil {
			raw = protowire.AppendVarint(append(raw, 0), uint64(s.Timestamp))
			raw = protowire.AppendFixed64(raw, math.Float64bits(s.Value))
			continue
		}
		bytes, err := s.Histogram.Marshal()
		if err != nil {
			return nil, err
		}
		raw = protowire.AppendBytes(append(raw, 1), bytes)
	}
	return raw, nil
}

func readJournalTyped(raw []byte, count uint64, unsealed bool) ([]prom.SelectSample, prom.SelectSample, []byte, error) {
	var last prom.SelectSample
	var samples []prom.SelectSample
	if count > uint64(len(raw)/2) {
		return nil, last, nil, errors.New("invalid Prometheus journal typed sample count")
	}
	if unsealed {
		samples = make([]prom.SelectSample, 0, count)
	}
	for i := uint64(0); i < count; i++ {
		var sample prom.SelectSample
		if len(raw) == 0 {
			return nil, last, nil, errors.New("truncated Prometheus journal typed sample")
		}
		switch raw[0] {
		case 0:
			ts, n := protowire.ConsumeVarint(raw[1:])
			if n < 0 {
				return nil, last, nil, protowire.ParseError(n)
			}
			bits, b := protowire.ConsumeFixed64(raw[1+n:])
			if b < 0 {
				return nil, last, nil, protowire.ParseError(b)
			}
			raw = raw[1+n+b:]
			sample.Timestamp, sample.Value = int64(ts), math.Float64frombits(bits)
		case 1:
			b, n := protowire.ConsumeBytes(raw[1:])
			if n < 0 {
				return nil, last, nil, protowire.ParseError(n)
			}
			raw = raw[1+n:]
			h := new(histogramwire.Histogram)
			if err := h.Unmarshal(b); err != nil {
				return nil, last, nil, err
			}
			sample.Timestamp, sample.Histogram = h.Timestamp, h
		default:
			return nil, last, nil, errors.New("unknown Prometheus journal sample type")
		}
		if i != 0 && sample.Timestamp <= last.Timestamp {
			return nil, last, nil, errors.New("unordered Prometheus journal samples")
		}
		last = sample
		if unsealed {
			samples = append(samples, sample)
		}
	}
	return samples, last, raw, nil
}
