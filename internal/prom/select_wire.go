package prom

import (
	"bufio"
	"context"
	"errors"
	"io"
	"math"

	"github.com/prometheus/prometheus/model/labels"
	"google.golang.org/protobuf/encoding/protowire"
)

const SelectContentType = "application/x-carbon-prometheus-protobuf"
const selectVersion = 1
const maxSelectFrame = 256 << 20

var (
	errSelectType       = errors.New("invalid select wire type")
	ErrUnsupportedValue = errors.New("select v1 requires float samples")
	ErrSelectFrameSize  = errors.New("select series frame too large")
)

// DecodeSelectRequest accepts the scalar v1 request used by CarbonAPI.
func DecodeSelectRequest(b []byte) (SelectRequest, error) {
	var req SelectRequest
	var version uint64
	err := walkSelectWire(b, func(n protowire.Number, typ protowire.Type, data []byte, v uint64) error {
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
			var matcher Matcher
			err := walkSelectWire(data, func(n protowire.Number, typ protowire.Type, value []byte, _ uint64) error {
				if typ != protowire.BytesType {
					return errSelectType
				}
				switch n {
				case 1:
					matcher.Name = string(value)
				case 2:
					matcher.Value = string(value)
				case 3:
					matcher.Type = string(value)
				default:
					return errors.New("unsupported select matcher field")
				}
				return nil
			})
			if err != nil {
				return err
			}
			req.Matchers = append(req.Matchers, matcher)
		case 8, 11:
			if typ != protowire.BytesType {
				return errSelectType
			}
			if n == 8 {
				req.Label = string(data)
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
	if version != selectVersion {
		return SelectRequest{}, errors.New("unsupported select version")
	}
	return req, nil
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

// ValidateSelectResponse runs before HTTP headers are sent, including for
// unsupported typed values and frames the v1 client cannot read.
func ValidateSelectResponse(ctx context.Context, series []SelectSeries) error {
	for _, row := range series {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(row.Samples) > maxSelectFrame/8 {
			return ErrSelectFrameSize
		}
		var size, deltas int
		row.Labels.Range(func(l labels.Label) {
			n := protowire.SizeTag(1) + protowire.SizeBytes(len(l.Name)) +
				protowire.SizeTag(2) + protowire.SizeBytes(len(l.Value))
			size += protowire.SizeTag(1) + protowire.SizeBytes(n)
		})
		var previous int64
		for i, point := range row.Samples {
			if i%4096 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if point.Histogram != nil {
				return ErrUnsupportedValue
			}
			deltas += protowire.SizeVarint(protowire.EncodeZigZag(point.Timestamp - previous))
			previous = point.Timestamp
			if size+deltas+8*(i+1) > maxSelectFrame {
				return ErrSelectFrameSize
			}
		}
		size += protowire.SizeTag(3) + protowire.SizeBytes(deltas) +
			protowire.SizeTag(4) + protowire.SizeBytes(8*len(row.Samples))
		if size > maxSelectFrame {
			return ErrSelectFrameSize
		}
	}
	return ctx.Err()
}

// WriteSelectResponse streams one prevalidated v1 series frame at a time.
// Its float column uses fixed64 bits and its timestamps use zigzag deltas.
func WriteSelectResponse(ctx context.Context, dst io.Writer, series []SelectSeries) error {
	w := bufio.NewWriterSize(dst, 64<<10)
	if _, err := w.Write([]byte{0x08, selectVersion}); err != nil {
		return err
	}
	var frame, label, deltas, values []byte
	for _, row := range series {
		if err := ctx.Err(); err != nil {
			return err
		}
		frame, deltas, values = frame[:0], deltas[:0], values[:0]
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
			deltas = protowire.AppendVarint(deltas, protowire.EncodeZigZag(point.Timestamp-previous))
			values = protowire.AppendFixed64(values, math.Float64bits(point.Value))
			previous = point.Timestamp
		}
		if len(values) != 0 {
			frame = wireMessage(frame, 3, deltas)
			frame = wireMessage(frame, 4, values)
		}
		var header [20]byte
		t := protowire.AppendTag(header[:0], 2, protowire.BytesType)
		t = protowire.AppendVarint(t, uint64(len(frame)))
		if _, err := w.Write(t); err != nil {
			return err
		}
		if _, err := w.Write(frame); err != nil {
			return err
		}
	}
	return w.Flush()
}
