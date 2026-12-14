package v2daemon

import (
	"errors"
	"math"
	"slices"
	"unicode/utf8"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/klauspost/compress/zstd"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"google.golang.org/protobuf/encoding/protowire"
)

// Prometheus request payloads use the donor's compressed typed journal format.
// A float entry is a canonical identity followed by an ordered run of XOR chunks.
const (
	promJournalFloat     byte = 1
	promJournalChunkRows      = math.MaxUint16
)

type promJournalEncoder struct {
	zstd *zstd.Encoder
	raw  []byte
}

func (enc *promJournalEncoder) encode(req promRequest) ([]byte, error) {
	tenant := req.tenant
	if tenant == "" || !utf8.ValidString(tenant) {
		return nil, errors.New("Prometheus tenant must be nonempty UTF-8")
	}
	raw := protowire.AppendString(enc.raw[:0], tenant)
	var chunk chunkenc.XORChunk
	var scratch [512]byte
	for _, series := range req.batch {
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
	enc.raw = raw
	return enc.zstd.EncodeAll(raw, nil), nil
}

// promJournalReplay reuses the validation and XOR iterator scratch across
// records. Sealed records need the last point per series for admission, while
// the unsealed tail also needs the full runs for read visibility.
type promJournalReplay struct {
	labels []prom.Label
	chunk  chunkenc.XORChunk
	iter   chunkenc.Iterator
}

func (r *promJournalReplay) visit(raw []byte, unsealed bool, visit func(string, string, points.Point, []points.Point)) error {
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
		name, n := protowire.ConsumeString(raw[1:])
		if n < 0 {
			return protowire.ParseError(n)
		}
		raw = raw[1+n:]
		if kind != promJournalFloat {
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
		visit(tenant, name, last, data)
	}
	return nil
}
