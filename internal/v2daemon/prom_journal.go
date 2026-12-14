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

func decodePromJournal(raw []byte) (promRequest, error) {
	tenant, n := protowire.ConsumeString(raw)
	req := promRequest{tenant: tenant}
	if n < 0 || tenant == "" || !utf8.ValidString(tenant) {
		return req, errors.New("invalid Prometheus input tenant")
	}
	raw = raw[n:]
	var chunk chunkenc.XORChunk
	var it chunkenc.Iterator
	for len(raw) != 0 {
		kind := raw[0]
		body, n := protowire.ConsumeBytes(raw[1:])
		if n < 0 {
			return req, protowire.ParseError(n)
		}
		raw = raw[1+n:]
		if kind != promJournalFloat {
			return req, errors.New("unknown Prometheus journal series encoding")
		}
		name := string(body)
		tenant, _, err := prom.Parse(name)
		if err != nil || tenant != req.tenant {
			return req, errors.New("invalid Prometheus journal series identity")
		}
		count, n := protowire.ConsumeVarint(raw)
		if n < 0 || count == 0 {
			return req, errors.New("invalid Prometheus journal sample count")
		}
		raw = raw[n:]
		series := prom.FloatSeries{Name: name}
		for count > 0 {
			b, n := protowire.ConsumeBytes(raw)
			if n < 0 || len(b) < 2 {
				return req, errors.New("invalid Prometheus journal XOR chunk")
			}
			raw = raw[n:]
			chunk.Reset(b)
			size := min(count, math.MaxUint16)
			if uint64(chunk.NumSamples()) != size {
				return req, errors.New("invalid Prometheus journal XOR sample count")
			}
			series.Data = slices.Grow(series.Data, int(size))
			it = chunk.Iterator(it)
			for it.Next() == chunkenc.ValFloat {
				ts, value := it.At()
				if len(series.Data) > 0 && ts <= series.Data[len(series.Data)-1].Timestamp {
					return req, errors.New("unordered Prometheus journal samples")
				}
				series.Data = append(series.Data, points.Point{Timestamp: ts, Value: value})
			}
			if err := it.Err(); err != nil {
				return req, err
			}
			count -= size
		}
		req.batch = append(req.batch, series)
	}
	if len(req.batch) == 0 {
		return req, errors.New("empty Prometheus input request")
	}
	return req, nil
}
