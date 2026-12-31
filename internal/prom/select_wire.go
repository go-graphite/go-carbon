package prom

import (
	"bufio"
	"context"
	"errors"
	"io"
	"math"
	"slices"
	"strings"

	publicprom "github.com/go-graphite/go-carbon/prom"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	"google.golang.org/protobuf/encoding/protowire"
)

const SelectContentType = "application/x-carbon-prometheus-protobuf"
const (
	selectVersion          = 1
	selectHistogramVersion = 3
	SelectXORVersion       = 5
)

// MaxSelectFrame is the largest supported series payload.
const MaxSelectFrame = publicprom.MaxSelectFrame

var (
	errSelectType       = errors.New("invalid select wire type")
	ErrUnsupportedValue = errors.New("select v1 requires float samples")
	ErrSelectFrameSize  = errors.New("select series frame too large")
)

// DecodeSelectRequest accepts the scalar v1 request and negotiated v4 windows.
func DecodeSelectRequest(b []byte) (SelectRequest, error) {
	// The encoder writes the version first. Try the common window framing
	// directly and retain the full scan for reordered fields or errors.
	if len(b) >= 2 && b[0] == 8 && b[1] == publicprom.SelectWindowVersion {
		if req, err := decodeSelectRequest(b, true, false); err == nil {
			return req, nil
		}
	}
	req, err := decodeSelectRequest(b, false, false)
	if err == nil {
		return req, nil
	}
	var version uint64
	if walkSelectWire(b, func(n protowire.Number, typ protowire.Type, _ []byte, v uint64) error {
		if n == 1 && typ == protowire.VarintType {
			version = v
		}
		return nil
	}) == nil && version == publicprom.SelectWindowVersion {
		return decodeSelectRequest(b, true, false)
	}
	return SelectRequest{}, err
}

// DecodeSelectOfferFallback keeps only the ordinary Select fields. Use it
// when an optional mode cannot be decoded. Malformed base fields still fail.
func DecodeSelectOfferFallback(b []byte) (SelectRequest, error) {
	return decodeSelectRequest(b, false, true)
}

func decodeSelectRequest(b []byte, windows, fallback bool) (SelectRequest, error) {
	var req SelectRequest
	var firstMatchers [4]Matcher
	matcherCount := 0
	var version uint64
	err := walkSelectWire(b, func(n protowire.Number, typ protowire.Type, data []byte, v uint64) error {
		if fallback && (n > 8 && n != 16 || n == 6) {
			return nil
		}
		switch n {
		case 1, 4, 5, 7, 16:
			if typ != protowire.VarintType {
				return errSelectType
			}
			switch n {
			case 1:
				version = v
			case 4:
				req.Start = int64(v)
			case 5:
				req.End = int64(v)
			case 7, 16:
				if v > 1 {
					return errors.New("invalid select boolean")
				}
				if n == 7 {
					req.LabelsOnly = v != 0
				}
				// Federation is implemented by the frontend. The backend
				// always serves exactly the tenant specified in the request.
			}
		case 2, 3:
			if typ != protowire.BytesType {
				return errSelectType
			}
			if n == 2 {
				req.Tenant = string(data)
				break
			}
			matcher, err := decodeSelectMatcher(data)
			if err != nil {
				return err
			}
			if matcherCount < len(firstMatchers) {
				firstMatchers[matcherCount] = matcher
			} else {
				if matcherCount == len(firstMatchers) {
					req.Matchers = make([]Matcher, matcherCount, 2*matcherCount)
					copy(req.Matchers, firstMatchers[:])
				}
				req.Matchers = append(req.Matchers, matcher)
			}
			matcherCount++
		case 6, 9, 10, 12, 13, 14, 15:
			if !windows {
				return errors.New("unsupported select request field")
			}
			if typ != protowire.VarintType {
				return errSelectType
			}
			switch n {
			case 6:
				// The range request format reserves this field for discovery limits.
				if v != 0 {
					return errors.New("unsupported select limit")
				}
			case 9:
				req.Step = int64(v)
			case 10:
				req.Range = int64(v)
			case 12:
				req.Lookback = int64(v)
			case 13:
				if v > math.MaxUint32 {
					return errors.New("invalid select window mode")
				}
				req.Mode = uint32(v)
			case 14:
				req.EvalStart = int64(v)
			case 15:
				req.EvalEnd = int64(v)
			}
		case 17, 18, 22:
			if typ != protowire.BytesType {
				return errSelectType
			}
			switch n {
			case 17:
				req.JoinLabels = append(req.JoinLabels, string(data))
			case 18:
				req.JoinKeys = append(req.JoinKeys, string(data))
			case 22:
				req.Aggregate.Grouping = append(req.Aggregate.Grouping, string(data))
			}
		case 29:
			if typ != protowire.VarintType || !windows || v != 1 {
				return errors.New("invalid select range rate info hint")
			}
			req.RangeRateInfo = true
		case 19, 20, 21, 23, 24, 25, 26, 27, 28:
			if typ != protowire.VarintType {
				return errSelectType
			}
			switch n {
			case 19:
				if v > math.MaxUint32 {
					return errors.New("invalid select join series limit")
				}
				req.JoinSeriesLimit = uint32(v)
			case 20, 23, 28:
				if v > 1 {
					return errors.New("invalid select boolean")
				}
				switch n {
				case 20:
					req.JoinPeer = v == 1
				case 23:
					req.Aggregate.Without = v == 1
				case 28:
					req.Aggregate.MQEOrder = v == 1
				}
			case 21:
				req.Aggregate.Op = publicprom.AggregateOp(v)
			case 24:
				req.Aggregate.Start = int64(v)
			case 25:
				req.Aggregate.End = int64(v)
			case 26:
				req.Aggregate.Step = int64(v)
			case 27:
				req.Aggregate.Lookback = int64(v)
			}
		case 8, 11:
			if typ != protowire.BytesType {
				return errSelectType
			}
			if n == 8 {
				req.Label = string(data)
			} else if windows {
				req.Func = string(data)
			} else if string(data) != "series" {
				return errors.New("unsupported select function")
			}
		default:
			return errors.New("unsupported select request field")
		}
		return nil
	})
	if err != nil {
		return SelectRequest{}, err
	}
	if windows {
		if version != publicprom.SelectWindowVersion {
			return SelectRequest{}, errors.New("unsupported select version")
		}
		check := req
		check.Func = ""
		if _, ok := check.ReadWindows(); !ok || req.LabelsOnly || req.Label != "" {
			return SelectRequest{}, errors.New("invalid sample window selection")
		}
	} else if version != selectVersion && !(fallback && version == publicprom.SelectWindowVersion) {
		return SelectRequest{}, errors.New("unsupported select version")
	}
	if matcherCount > 0 && matcherCount <= len(firstMatchers) {
		req.Matchers = slices.Clone(firstMatchers[:matcherCount])
	}
	return req, nil
}

func decodeSelectMatcher(data []byte) (Matcher, error) {
	var name, value, kind []byte
	err := walkSelectWire(data, func(n protowire.Number, typ protowire.Type, data []byte, _ uint64) error {
		if typ != protowire.BytesType {
			return errSelectType
		}
		switch n {
		case 1:
			name = data
		case 2:
			value = data
		case 3:
			kind = data
		default:
			return errors.New("unsupported select matcher field")
		}
		return nil
	})
	if err != nil {
		return Matcher{}, err
	}
	// The strings share one owned allocation and outlive the wire buffer.
	var text strings.Builder
	text.Grow(len(name) + len(value) + len(kind))
	text.Write(name)
	text.Write(value)
	text.Write(kind)
	owned := text.String()
	return Matcher{Name: owned[:len(name)], Value: owned[len(name) : len(name)+len(value)], Type: owned[len(name)+len(value):]}, nil
}

func walkSelectWire(b []byte, visit func(protowire.Number, protowire.Type, []byte, uint64) error) error {
	for len(b) != 0 {
		n, typ, size := protowire.ConsumeTag(b)
		if size < 0 {
			return protowire.ParseError(size)
		}
		b = b[size:]
		var data []byte
		var value uint64
		switch typ {
		case protowire.BytesType:
			data, size = protowire.ConsumeBytes(b)
		case protowire.VarintType:
			value, size = protowire.ConsumeVarint(b)
		case protowire.Fixed32Type:
			_, size = protowire.ConsumeFixed32(b)
		case protowire.Fixed64Type:
			_, size = protowire.ConsumeFixed64(b)
		default:
			return errSelectType
		}
		if size < 0 {
			return protowire.ParseError(size)
		}
		if err := visit(n, typ, data, value); err != nil {
			return err
		}
		b = b[size:]
	}
	return nil
}

func wireString(b []byte, n protowire.Number, v string) []byte {
	return protowire.AppendString(protowire.AppendTag(b, n, protowire.BytesType), v)
}

func wireMessage(b []byte, n protowire.Number, v []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(b, n, protowire.BytesType), v)
}

// ValidateSelectResponse checks the classic v1 representation before headers are sent.
func ValidateSelectResponse(ctx context.Context, series []SelectSeries) error {
	_, err := ValidateSelectEncoding(ctx, series, false)
	return err
}

// ValidateSelectEncoding checks the frame limit and finds the wire version that
// the selected representations require. Histogram support must be negotiated.
func ValidateSelectEncoding(ctx context.Context, series []SelectSeries, histograms bool) (byte, error) {
	version := byte(selectVersion)
	for _, row := range series {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if len(row.Samples) > MaxSelectFrame/8 {
			return 0, ErrSelectFrameSize
		}
		var size, deltas, values int
		row.Labels.Range(func(l labels.Label) {
			n := protowire.SizeTag(1) + protowire.SizeBytes(len(l.Name)) +
				protowire.SizeTag(2) + protowire.SizeBytes(len(l.Value))
			size += protowire.SizeTag(1) + protowire.SizeBytes(n)
		})
		if len(row.RangeOrder) > MaxSelectFrame {
			return 0, ErrSelectFrameSize
		}
		if len(row.RangeOrder) != 0 {
			size += protowire.SizeTag(8) + protowire.SizeBytes(rangeOrderSize(row.RangeOrder))
		}
		if len(row.XORChunks) != 0 {
			version = SelectXORVersion
			if len(row.XORChunks) > MaxSelectFrame || size+protowire.SizeTag(6)+protowire.SizeBytes(len(row.XORChunks)) > MaxSelectFrame {
				return 0, ErrSelectFrameSize
			}
			continue
		}
		if block := row.Packed; block != nil {
			size += protowire.SizeTag(3) + protowire.SizeBytes(len(block.TimestampDeltas)) +
				protowire.SizeTag(4) + protowire.SizeBytes(len(block.Values))
			if size > MaxSelectFrame {
				return 0, ErrSelectFrameSize
			}
			continue
		}
		var previous int64
		for i, point := range row.Samples {
			if i%4096 == 0 {
				if err := ctx.Err(); err != nil {
					return 0, err
				}
			}
			if point.Histogram != nil {
				if !histograms {
					return 0, ErrUnsupportedValue
				}
				version = selectHistogramVersion
				data, err := selectHistogram(point)
				if err != nil {
					return 0, err
				}
				size += protowire.SizeTag(5) + protowire.SizeBytes(len(data))
			} else {
				deltas += protowire.SizeVarint(protowire.EncodeZigZag(point.Timestamp - previous))
				previous = point.Timestamp
				values += 8
			}
			if size+deltas+values > MaxSelectFrame {
				return 0, ErrSelectFrameSize
			}
		}
		size += protowire.SizeTag(3) + protowire.SizeBytes(deltas) +
			protowire.SizeTag(4) + protowire.SizeBytes(values)
		if size > MaxSelectFrame {
			return 0, ErrSelectFrameSize
		}
	}
	return version, ctx.Err()
}

func rangeOrderSize(order []uint32) int {
	var size int
	for _, entry := range order {
		size += protowire.SizeVarint(uint64(entry))
	}
	return size
}

func selectHistogram(point SelectSample) ([]byte, error) {
	h := *point.Histogram
	h.Timestamp = point.Timestamp
	return h.Marshal()
}

// WriteSelectResponse streams one prevalidated v1 series frame at a time.
// Its float column uses fixed64 bits and its timestamps use zigzag deltas.
func WriteSelectResponse(ctx context.Context, dst io.Writer, series []SelectSeries) error {
	return WriteSelectEncoding(ctx, dst, series, selectVersion)
}

// WriteSelectEncoding streams the representation selected by ValidateSelectEncoding.
func WriteSelectEncoding(ctx context.Context, dst io.Writer, series []SelectSeries, version byte) error {
	return WriteSelectEncodingAndRelease(ctx, dst, series, version, nil)
}

// WriteSelectEncodingAndRelease releases each owned row as soon as the encoder
// and writer have consumed it. The caller supplies the row's accounting.
func WriteSelectEncodingAndRelease(ctx context.Context, dst io.Writer, series []SelectSeries, version byte, release func(SelectSeries)) error {
	w := bufio.NewWriterSize(dst, 64<<10)
	if _, err := w.Write([]byte{0x08, version}); err != nil {
		return err
	}
	var encoder SelectFrameEncoder
	for i, row := range series {
		if err := encoder.Write(ctx, w, row); err != nil {
			return err
		}
		if release != nil {
			series[i] = SelectSeries{}
			release(row)
		}
	}
	if version == SelectXORVersion {
		if err := FinishSelectChunkEncoding(w); err != nil {
			return err
		}
	}
	return w.Flush()
}

// SelectFrameEncoder writes prevalidated individual sample frames. Its caller
// writes the response version and any terminator. The buffers are reused.
type SelectFrameEncoder struct {
	frame, label, deltas, values []byte
}

func (e *SelectFrameEncoder) Write(ctx context.Context, w io.Writer, row SelectSeries) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	frame, label := e.frame[:0], e.label[:0]
	deltas, values := e.deltas[:0], e.values[:0]
	row.Labels.Range(func(l labels.Label) {
		label = wireString(label[:0], 1, l.Name)
		label = wireString(label, 2, l.Value)
		frame = wireMessage(frame, 1, label)
	})
	var previous int64
	for i, point := range row.Samples {
		if i%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if point.Histogram != nil {
			data, err := selectHistogram(point)
			if err != nil {
				return err
			}
			frame = wireMessage(frame, 5, data)
			continue
		}
		deltas = protowire.AppendVarint(deltas, protowire.EncodeZigZag(point.Timestamp-previous))
		values = protowire.AppendFixed64(values, math.Float64bits(point.Value))
		previous = point.Timestamp
	}
	if len(row.XORChunks) != 0 {
		frame = wireMessage(frame, 6, row.XORChunks)
	}
	if len(row.RangeOrder) != 0 {
		frame = protowire.AppendTag(frame, 8, protowire.BytesType)
		frame = protowire.AppendVarint(frame, uint64(rangeOrderSize(row.RangeOrder)))
		for _, entry := range row.RangeOrder {
			frame = protowire.AppendVarint(frame, uint64(entry))
		}
	}
	e.deltas, e.values = deltas, values
	if block := row.Packed; block != nil {
		deltas, values = block.TimestampDeltas, block.Values
	}
	if len(values) != 0 {
		frame = wireMessage(frame, 3, deltas)
		frame = wireMessage(frame, 4, values)
	}
	e.frame, e.label = frame, label
	var header [20]byte
	t := protowire.AppendTag(header[:0], 2, protowire.BytesType)
	t = protowire.AppendVarint(t, uint64(len(frame)))
	if _, err := w.Write(t); err != nil {
		return err
	}
	if _, err := w.Write(frame); err != nil {
		return err
	}
	return nil
}

// ValidateSelectChunkEncoding checks source chunk frame sizes before the
// handler acknowledges the offer.
func ValidateSelectChunkEncoding(ctx context.Context, rows []publicprom.SelectChunkSeries) error {
	var row prompb.ChunkedSeries
	for _, series := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		row.Labels = prompb.FromLabels(series.Labels, row.Labels)
		row.Chunks = series.Chunks
		if row.Size() > MaxSelectFrame {
			return ErrSelectFrameSize
		}
	}
	return ctx.Err()
}

// WriteSelectChunkEncoding writes the v6 header, one ChunkedSeries protobuf
// per frame, and the required end marker.
func WriteSelectChunkEncoding(ctx context.Context, dst io.Writer, rows []publicprom.SelectChunkSeries) error {
	return WriteSelectChunkEncodingAndRelease(ctx, dst, rows, nil)
}

// WriteSelectChunkEncodingAndRelease releases each owned chunk row after
// the encoder and writer have consumed it.
func WriteSelectChunkEncodingAndRelease(ctx context.Context, dst io.Writer, rows []publicprom.SelectChunkSeries, release func(publicprom.SelectChunkSeries)) error {
	w := bufio.NewWriterSize(dst, 64<<10)
	if _, err := w.Write([]byte{0x08, publicprom.SelectSourceChunksVersion}); err != nil {
		return err
	}
	var encoder SelectChunkFrameEncoder
	for i, row := range rows {
		if err := encoder.Write(ctx, w, row); err != nil {
			return err
		}
		if release != nil {
			rows[i] = publicprom.SelectChunkSeries{}
			release(row)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := FinishSelectChunkEncoding(w); err != nil {
		return err
	}
	return w.Flush()
}

// SelectChunkFrameEncoder reuses protobuf scratch across source chunk rows.
type SelectChunkFrameEncoder struct {
	labels []prompb.Label
	frame  []byte
}

func (e *SelectChunkFrameEncoder) Write(ctx context.Context, w io.Writer, series publicprom.SelectChunkSeries) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.labels = prompb.FromLabels(series.Labels, e.labels)
	row := prompb.ChunkedSeries{Labels: e.labels, Chunks: series.Chunks}
	size := row.Size()
	if size > MaxSelectFrame {
		return ErrSelectFrameSize
	}
	if cap(e.frame) < size {
		e.frame = make([]byte, size)
	}
	e.frame = e.frame[:size]
	if _, err := row.MarshalToSizedBuffer(e.frame); err != nil {
		return err
	}
	var header [20]byte
	field := protowire.AppendTag(header[:0], 2, protowire.BytesType)
	field = protowire.AppendVarint(field, uint64(size))
	if _, err := w.Write(field); err != nil {
		return err
	}
	_, err := w.Write(e.frame)
	return err
}

// FinishSelectChunkEncoding writes the required v5 or v6 end marker.
func FinishSelectChunkEncoding(w io.Writer) error {
	_, err := w.Write([]byte{0x20, 1})
	return err
}
