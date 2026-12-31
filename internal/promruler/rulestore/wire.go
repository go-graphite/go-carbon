package rulestore

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/types/known/durationpb"
)

type wireExtras struct {
	unknown   []byte
	durations map[protowire.Number][]byte
}

type wireField struct {
	number protowire.Number
	kind   protowire.Type
	raw    []byte
	value  []byte
}

// The schema names are used in diagnostics returned by the config API.
var (
	groupFields = [...]string{
		1: "Name", 2: "Namespace", 3: "Interval", 4: "Rules", 6: "User", 9: "Options",
		10: "SourceTenants", 11: "EvaluationDelay", 12: "AlignEvaluationTimeOnInterval",
		13: "QueryOffset", 14: "Labels", 15: "Limit",
	}
	ruleFields = [...]string{
		1: "Expr", 2: "Record", 3: "Alert", 4: "For", 5: "Labels", 6: "Annotations", 13: "KeepFiringFor",
	}
	labelFields    = [...]string{1: "Name", 2: "Value"}
	durationFields = [...]string{1: "Seconds", 2: "Nanos"}
	optionFields   = [...]string{1: "TypeUrl", 2: "Value"}
)

type wrongWireType protowire.Type

func (kind wrongWireType) Error() string { return fmt.Sprintf("proto: wrong wireType = %d", kind) }

func scan(data []byte, names []string, visit func(wireField) error) error {
	for len(data) > 0 {
		number, kind, tag := protowire.ConsumeTag(data)
		if tag < 0 {
			return protowire.ParseError(tag)
		}
		size := protowire.ConsumeFieldValue(number, kind, data[tag:])
		if size < 0 {
			return protowire.ParseError(size)
		}
		end := tag + size
		if err := visit(wireField{number, kind, data[:end], data[tag:end]}); err != nil {
			var kind wrongWireType
			if int(number) < len(names) && errors.As(err, &kind) {
				return fmt.Errorf("%w for field %s", kind, names[number])
			}
			return err
		}
		data = data[end:]
	}
	return nil
}

func (f wireField) bytes() ([]byte, error) {
	if f.kind != protowire.BytesType {
		return nil, wrongWireType(f.kind)
	}
	value, _ := protowire.ConsumeBytes(f.value)
	return value, nil
}

func (f wireField) text(dst *string) error {
	value, err := f.bytes()
	if err == nil {
		*dst = string(value)
	}
	return err
}

func (f wireField) integer() (uint64, error) {
	if f.kind != protowire.VarintType {
		return 0, wrongWireType(f.kind)
	}
	value, _ := protowire.ConsumeVarint(f.value)
	return value, nil
}

func (extras *wireExtras) duration(f wireField, dst *time.Duration) error {
	value, err := f.bytes()
	if err != nil {
		return err
	}
	var d durationpb.Duration
	err = scan(value, durationFields[:], func(part wireField) error {
		switch part.number {
		case 1, 2:
			n, err := part.integer()
			if part.number == 1 {
				d.Seconds = int64(n)
			} else {
				d.Nanos = int32(n)
			}
			return err
		default:
			if extras.durations == nil {
				extras.durations = make(map[protowire.Number][]byte)
			}
			extras.durations[f.number] = append(extras.durations[f.number], part.raw...)
			return nil
		}
	})
	if err != nil {
		return err
	}
	if err := d.CheckValid(); err != nil {
		return err
	}
	*dst = d.AsDuration()
	roundTrip := durationpb.New(*dst)
	if roundTrip.Seconds != d.Seconds || roundTrip.Nanos != d.Nanos {
		return fmt.Errorf("duration overflows time.Duration")
	}
	return nil
}

func appendBytes(dst []byte, n protowire.Number, value []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(dst, n, protowire.BytesType), value)
}

func appendText(dst []byte, n protowire.Number, value string) []byte {
	if value == "" {
		return dst
	}
	return protowire.AppendString(protowire.AppendTag(dst, n, protowire.BytesType), value)
}

func appendInt(dst []byte, n protowire.Number, value int64) []byte {
	if value == 0 {
		return dst
	}
	return protowire.AppendVarint(protowire.AppendTag(dst, n, protowire.VarintType), uint64(value))
}

func (extras wireExtras) putDuration(dst []byte, n protowire.Number, value time.Duration) []byte {
	var buf [24]byte
	body := appendInt(buf[:0], 1, int64(value/time.Second))
	body = appendInt(body, 2, int64(value%time.Second))
	return appendBytes(dst, n, append(body, extras.durations[n]...))
}

func appendLabels(dst []byte, n protowire.Number, labels []Label) []byte {
	for _, label := range labels {
		var buf [64]byte
		body := appendText(buf[:0], 1, label.Name)
		body = appendText(body, 2, label.Value)
		dst = appendBytes(dst, n, append(body, label.unknown...))
	}
	return dst
}

func (f wireField) label(dst *[]Label) error {
	body, err := f.bytes()
	if err != nil {
		return err
	}
	var label Label
	if err := scan(body, labelFields[:], func(part wireField) error {
		switch part.number {
		case 1:
			return part.text(&label.Name)
		case 2:
			return part.text(&label.Value)
		default:
			label.unknown = append(label.unknown, part.raw...)
			return nil
		}
	}); err != nil {
		return err
	}
	*dst = append(*dst, label)
	return nil
}

func decodeRule(data []byte) (Rule, error) {
	var r Rule
	err := scan(data, ruleFields[:], func(f wireField) error {
		switch f.number {
		case 1:
			return f.text(&r.Expr)
		case 2:
			return f.text(&r.Record)
		case 3:
			return f.text(&r.Alert)
		case 4:
			return r.wire.duration(f, &r.For)
		case 5:
			return f.label(&r.Labels)
		case 6:
			return f.label(&r.Annotations)
		case 13:
			return r.wire.duration(f, &r.KeepFiringFor)
		default:
			r.wire.unknown = append(r.wire.unknown, f.raw...)
			return nil
		}
	})
	return r, err
}

func encodeRule(dst []byte, r Rule) []byte {
	dst = appendText(dst, 1, r.Expr)
	dst = appendText(dst, 2, r.Record)
	dst = appendText(dst, 3, r.Alert)
	dst = r.wire.putDuration(dst, 4, r.For)
	dst = appendLabels(dst, 5, r.Labels)
	dst = appendLabels(dst, 6, r.Annotations)
	dst = r.wire.putDuration(dst, 13, r.KeepFiringFor)
	return append(dst, r.wire.unknown...)
}

// Decode reads a Mimir protobuf object and owns a copy of every retained byte.
func Decode(data []byte) (Group, error) {
	var g Group
	err := scan(data, groupFields[:], func(f wireField) error {
		switch f.number {
		case 1:
			return f.text(&g.Name)
		case 2:
			return f.text(&g.Namespace)
		case 3:
			return g.wire.duration(f, &g.Interval)
		case 4:
			body, err := f.bytes()
			if err != nil {
				return err
			}
			rule, err := decodeRule(body)
			if err == nil {
				g.Rules = append(g.Rules, rule)
			}
			return err
		case 6:
			return f.text(&g.User)
		case 9:
			value, err := f.bytes()
			if err != nil {
				return err
			}
			// Check the known Any envelope while retaining its exact contents.
			if err := scan(value, optionFields[:], func(part wireField) error {
				if part.number == 1 || part.number == 2 {
					_, err := part.bytes()
					return err
				}
				return nil
			}); err != nil {
				return err
			}
			g.Options = append(g.Options, bytes.Clone(value))
			return nil
		case 10:
			value, err := f.bytes()
			if err == nil {
				g.SourceTenants = append(g.SourceTenants, string(value))
			}
			return err
		case 11:
			return g.wire.duration(f, &g.EvaluationDelay)
		case 12:
			value, err := f.integer()
			g.AlignEvaluationTimeOnInterval = value != 0
			return err
		case 13:
			return g.wire.duration(f, &g.QueryOffset)
		case 14:
			return f.label(&g.Labels)
		case 15:
			value, err := f.integer()
			g.Limit = int32(value)
			return err
		default:
			g.wire.unknown = append(g.wire.unknown, f.raw...)
			return nil
		}
	})
	if err != nil {
		return Group{}, err
	}

	// Mimir-produced objects already use canonical order. Keep the original
	// image only when needed to preserve an untouched noncanonical object.
	canonical := encodeGroup(g)
	if !bytes.Equal(data, canonical) {
		g.original, g.canonical = bytes.Clone(data), canonical
	}
	return g, nil
}

// Encode emits the Mimir writer's field order and default duration messages.
// Unchanged decoded objects retain their original bytes, including extensions.
func Encode(g Group) []byte {
	result := encodeGroup(g)
	if g.original != nil && bytes.Equal(result, g.canonical) {
		return bytes.Clone(g.original)
	}
	return result
}

func encodeGroup(g Group) []byte {
	var dst []byte
	dst = appendText(dst, 1, g.Name)
	dst = appendText(dst, 2, g.Namespace)
	dst = g.wire.putDuration(dst, 3, g.Interval)
	var ruleBuf []byte
	for _, rule := range g.Rules {
		ruleBuf = encodeRule(ruleBuf[:0], rule)
		dst = appendBytes(dst, 4, ruleBuf)
	}
	dst = appendText(dst, 6, g.User)
	for _, option := range g.Options {
		dst = appendBytes(dst, 9, option)
	}
	for _, source := range g.SourceTenants {
		dst = appendBytes(dst, 10, []byte(source))
	}
	dst = g.wire.putDuration(dst, 11, g.EvaluationDelay)
	if g.AlignEvaluationTimeOnInterval {
		dst = appendInt(dst, 12, 1)
	}
	dst = g.wire.putDuration(dst, 13, g.QueryOffset)
	dst = appendLabels(dst, 14, g.Labels)
	dst = appendInt(dst, 15, int64(g.Limit))
	return append(dst, g.wire.unknown...)
}
