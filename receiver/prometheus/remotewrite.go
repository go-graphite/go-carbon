package prometheus

import (
	"errors"
	"fmt"
	"math"
	"unsafe"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"google.golang.org/protobuf/encoding/protowire"
)

var errTypedWrite = errors.New("native histograms are unavailable on the float listener")

// Estimate batch capacity from the first few length-prefixed series in a
// large request. A bounded sample avoids a second walk over the entire body.
func (c *writeSeriesCollector) reserveFloats(body []byte) {
	const sampleSize = 16
	if len(body) < 128<<10 {
		return
	}
	rest := body
	for range sampleSize {
		if len(rest) == 0 || rest[0] != 0x0a {
			return
		}
		series, size := consumeWriteBytes(rest[1:])
		if size < 0 || len(series) == 0 {
			return
		}
		rest = rest[1+size:]
	}
	estimate := len(body) * sampleSize / (len(body) - len(rest))
	c.batch = make([]prom.WriteSeries, 0, min(4096, estimate+estimate/8))
}

// Decode ordinary RW1 floats into reusable scratch. The owner retries with
// the full codec when the request contains auxiliary data or histograms.
func decodeWrite(body []byte, rich, exemplars bool, rule *bool, visit func([]prom.Label, []points.Point) error) error {
	var ls []prom.Label
	var data []points.Point
	for len(body) != 0 {
		num, typ, n := consumeWriteTag(body)
		if n < 0 {
			return protowire.ParseError(n)
		}
		body = body[n:]
		switch num {
		case 4, 5:
			if rich {
				return unexpectedRW2Field(num)
			}
			return errors.New("received Remote Write 2.0 fields in a 1.0 message")
		case 1:
			if typ != protowire.BytesType {
				return wrongWriteWireType(typ, "Timeseries")
			}
			message, n := consumeWriteBytes(body)
			if n < 0 {
				return protowire.ParseError(n)
			}
			var err error
			ls, data, err = decodeSeries(message, ls[:0], data[:0], rich, exemplars)
			if err != nil {
				return err
			}
			if err := visit(ls, data); err != nil {
				return err
			}
			body = body[n:]
		case 2:
			if !rich {
				n := protowire.ConsumeFieldValue(num, typ, body)
				if n < 0 {
					return protowire.ParseError(n)
				}
				body = body[n:]
				continue
			}
			if typ != protowire.VarintType {
				return wrongWriteWireType(typ, "Source")
			}
			source, n := protowire.ConsumeVarint(body)
			if n < 0 {
				return protowire.ParseError(n)
			}
			*rule = source == 1
			body = body[n:]
			continue
		case 3:
			if rich {
				return errTypedWrite
			}
			fallthrough
		default:
			n := protowire.ConsumeFieldValue(num, typ, body)
			if n < 0 {
				return protowire.ParseError(n)
			}
			body = body[n:]
		}
	}
	return nil
}

func unexpectedRW2Field(num protowire.Number) error {
	if num == 4 {
		return errors.New("proto: Remote Write 2.0 field Symbols in non-Remote Write 2.0 message")
	}
	return errors.New("proto: Remote Write 2.0 field Timeseries in non-Remote Write 2.0 message")
}

func decodeSeries(body []byte, ls []prom.Label, data []points.Point, rich, exemplars bool) ([]prom.Label, []points.Point, error) {
	for len(body) != 0 {
		num, typ, n := consumeWriteTag(body)
		if n < 0 {
			return nil, nil, protowire.ParseError(n)
		}
		body = body[n:]
		if num == 4 || rich && (num == 6 || num == 3 && exemplars) {
			return nil, nil, errTypedWrite
		}
		if num != 1 && num != 2 {
			n := protowire.ConsumeFieldValue(num, typ, body)
			if n < 0 {
				return nil, nil, protowire.ParseError(n)
			}
			body = body[n:]
			continue
		}
		if typ != protowire.BytesType {
			fields := [...]string{"Labels", "Samples"}
			return nil, nil, wrongWriteWireType(typ, fields[num-1])
		}
		message, n := consumeWriteBytes(body)
		if n < 0 {
			return nil, nil, protowire.ParseError(n)
		}
		if num == 1 {
			label, err := decodeLabelFields(message)
			if err != nil {
				return nil, nil, err
			}
			ls = append(ls, label)
		} else {
			point, err := decodeFloatSample(message)
			if err != nil {
				return nil, nil, err
			}
			data = append(data, point)
		}
		body = body[n:]
	}
	return ls, data, nil
}

// RW1 fields use single-byte tags, and most labels have short lengths.
func consumeWriteTag(b []byte) (protowire.Number, protowire.Type, int) {
	tag := b[0]
	if tag >= 8 && tag < 128 {
		return protowire.Number(tag >> 3), protowire.Type(tag & 7), 1
	}
	return protowire.ConsumeTag(b)
}

func consumeWriteBytes(b []byte) ([]byte, int) {
	if len(b) != 0 {
		n := int(b[0])
		if n < 128 && n < len(b) {
			return b[1 : 1+n], 1 + n
		}
	}
	return protowire.ConsumeBytes(b)
}

func wrongWriteWireType(typ protowire.Type, field string) error {
	return fmt.Errorf("proto: wrong wireType = %d for field %s", typ, field)
}

func decodeLabelFields(b []byte) (prom.Label, error) {
	var l prom.Label
	for len(b) > 0 {
		num, typ, n := consumeWriteTag(b)
		if n < 0 {
			return l, protowire.ParseError(n)
		}
		b = b[n:]
		if num == 1 || num == 2 {
			if typ != protowire.BytesType {
				fields := [...]string{"Name", "Value"}
				return l, wrongWriteWireType(typ, fields[num-1])
			}
			v, n := consumeWriteBytes(b)
			if n < 0 {
				return l, protowire.ParseError(n)
			}
			b = b[n:]
			// Decoded fields borrow the request buffer until the collector returns.
			s := unsafe.String(unsafe.SliceData(v), len(v))
			if num == 1 {
				l.Name = s
			} else {
				l.Value = s
			}
			continue
		}
		n = protowire.ConsumeFieldValue(num, typ, b)
		if n < 0 {
			return l, protowire.ParseError(n)
		}
		b = b[n:]
	}
	return l, nil
}

func decodeFloatSample(b []byte) (points.Point, error) {
	var s points.Point
	for len(b) > 0 {
		num, typ, n := consumeWriteTag(b)
		if n < 0 {
			return s, protowire.ParseError(n)
		}
		b = b[n:]
		switch {
		case num == 1:
			if typ != protowire.Fixed64Type {
				return s, wrongWriteWireType(typ, "Value")
			}
			v, n := protowire.ConsumeFixed64(b)
			if n < 0 {
				return s, protowire.ParseError(n)
			}
			s.Value = math.Float64frombits(v)
			b = b[n:]
		case num == 2:
			if typ != protowire.VarintType {
				return s, wrongWriteWireType(typ, "Timestamp")
			}
			v, n := protowire.ConsumeVarint(b)
			if n < 0 {
				return s, protowire.ParseError(n)
			}
			s.Timestamp = int64(v)
			b = b[n:]
		default:
			n = protowire.ConsumeFieldValue(num, typ, b)
			if n < 0 {
				return s, protowire.ParseError(n)
			}
			b = b[n:]
		}
	}
	return s, nil
}
