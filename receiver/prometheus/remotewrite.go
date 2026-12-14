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

// decodeWrite reuses scratch between series. Optional RW1 metadata and
// exemplars have no effect on a float write. A histogram or RW2 envelope
// rejects the request before any of its samples reach the journal.
func decodeWrite(body []byte, visit func([]prom.Label, []points.Point) error) error {
	var ls []prom.Label
	var data []points.Point
	for len(body) != 0 {
		num, typ, n := protowire.ConsumeTag(body)
		if n < 0 {
			return protowire.ParseError(n)
		}
		body = body[n:]
		switch num {
		case 4, 5:
			return errors.New("received Remote Write 2.0 fields in a 1.0 message")
		case 1:
			if typ != protowire.BytesType {
				return wrongWriteWireType(typ, "Timeseries")
			}
			message, n := protowire.ConsumeBytes(body)
			if n < 0 {
				return protowire.ParseError(n)
			}
			var err error
			ls, data, err = decodeSeries(message, ls[:0], data[:0])
			if err != nil {
				return err
			}
			if err := visit(ls, data); err != nil {
				return err
			}
			body = body[n:]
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

func decodeSeries(body []byte, ls []prom.Label, data []points.Point) ([]prom.Label, []points.Point, error) {
	for len(body) != 0 {
		num, typ, n := protowire.ConsumeTag(body)
		if n < 0 {
			return nil, nil, protowire.ParseError(n)
		}
		body = body[n:]
		if num == 4 {
			return nil, nil, errors.New("native histograms are unavailable on the float listener")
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
		message, n := protowire.ConsumeBytes(body)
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

func wrongWriteWireType(typ protowire.Type, field string) error {
	return fmt.Errorf("proto: wrong wireType = %d for field %s", typ, field)
}

func decodeLabelFields(b []byte) (prom.Label, error) {
	var l prom.Label
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return l, protowire.ParseError(n)
		}
		b = b[n:]
		if num == 1 || num == 2 {
			if typ != protowire.BytesType {
				fields := [...]string{"Name", "Value"}
				return l, wrongWriteWireType(typ, fields[num-1])
			}
			v, n := protowire.ConsumeBytes(b)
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
		num, typ, n := protowire.ConsumeTag(b)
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
