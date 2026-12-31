// Package alertstore reads and writes Mimir 3.0.1 Alertmanager bucket objects.
package alertstore

import (
	"bytes"
	"fmt"
	"maps"
	"slices"

	"github.com/prometheus/alertmanager/cluster/clusterpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Config is the bucket representation of a tenant's config and template files.
// RawConfig is kept verbatim, including comments and whitespace.
type Config struct {
	Tenant    string
	RawConfig string
	Templates []Template

	unknown []byte
	wire    wireImage
}

type Template struct {
	Name string
	Body string

	unknown []byte
}

// ReplaceTemplates keeps the original order and extension fields of retained
// files. New files are ordered by name so identical writes use identical bytes.
func (c *Config) ReplaceTemplates(files map[string]string) {
	retained := make(map[string]bool, len(files))
	updated := make([]Template, 0, len(files))
	for _, tpl := range c.Templates {
		if body, ok := files[tpl.Name]; ok {
			tpl.Body = body
			updated = append(updated, tpl)
			retained[tpl.Name] = true
		}
	}
	for _, name := range slices.Sorted(maps.Keys(files)) {
		if !retained[name] {
			updated = append(updated, Template{Name: name, Body: files[name]})
		}
	}
	c.Templates = updated
}

func (c Config) Encode() []byte {
	return c.wire.encode(c.encode())
}

func (c Config) encode() []byte {
	data := appendString(nil, 1, c.Tenant)
	data = appendString(data, 2, c.RawConfig)
	for _, tpl := range c.Templates {
		body := appendString(nil, 1, tpl.Name)
		body = appendString(body, 2, tpl.Body)
		data = appendBytes(data, 3, append(body, tpl.unknown...))
	}
	return append(data, c.unknown...)
}

func DecodeConfig(data []byte) (Config, error) {
	var config Config
	for rest := data; len(rest) > 0; {
		field, next, err := readField(rest, 3)
		if err != nil {
			return Config{}, err
		}
		switch field.number {
		case 1:
			config.Tenant = string(field.value)
		case 2:
			config.RawConfig = string(field.value)
		case 3:
			tpl, err := decodeTemplate(field.value)
			if err != nil {
				return Config{}, err
			}
			config.Templates = append(config.Templates, tpl)
		default:
			config.unknown = append(config.unknown, field.wire...)
		}
		rest = next
	}
	config.wire = preserveWire(data, config.encode())
	return config, nil
}

func decodeTemplate(data []byte) (Template, error) {
	var tpl Template
	for len(data) > 0 {
		field, next, err := readField(data, 2)
		if err != nil {
			return Template{}, err
		}
		switch field.number {
		case 1:
			tpl.Name = string(field.value)
		case 2:
			tpl.Body = string(field.value)
		default:
			tpl.unknown = append(tpl.unknown, field.wire...)
		}
		data = next
	}
	return tpl, nil
}

// Extension used only for conditional writes. Native Mimir uses field 1.
const checkpointRevision protowire.Number = 51016

// Checkpoint is the bucket envelope around the upstream cluster state.
type Checkpoint struct {
	State    *clusterpb.FullState
	unknown  []byte
	revision []byte
}

func (c Checkpoint) encode() ([]byte, error) {
	state, err := proto.Marshal(c.State)
	if err != nil {
		return nil, err
	}
	out := protowire.AppendTag(nil, 1, protowire.BytesType)
	out = protowire.AppendBytes(out, state)
	out = append(out, c.unknown...)
	return append(out, c.revision...), nil
}

// DecodeFullState returns the upstream cluster state for inspection.
func DecodeFullState(data []byte) (*clusterpb.FullState, error) {
	checkpoint, err := decodeCheckpoint(data)
	return checkpoint.State, err
}

func decodeCheckpoint(data []byte) (Checkpoint, error) {
	out := Checkpoint{State: new(clusterpb.FullState)}
	for len(data) > 0 {
		field, next, err := readField(data, 1)
		if err != nil {
			return Checkpoint{}, fmt.Errorf("decode Alertmanager fullstate: %w", err)
		}
		switch {
		case field.number == 1:
			if err := (proto.UnmarshalOptions{Merge: true}).Unmarshal(field.value, out.State); err != nil {
				return Checkpoint{}, fmt.Errorf("decode Alertmanager state parts: %w", err)
			}
		case field.number == checkpointRevision:
			out.revision = append(out.revision, field.wire...)
		default:
			out.unknown = append(out.unknown, field.wire...)
		}
		data = next
	}
	return out, nil
}

// Canonical Mimir objects need no saved wire image. Keep the original encoding
// for untouched noncanonical objects, including unknown fields in any position.
type wireImage struct {
	original  []byte
	canonical []byte
}

func preserveWire(original, canonical []byte) wireImage {
	if bytes.Equal(original, canonical) {
		return wireImage{}
	}
	return wireImage{original: bytes.Clone(original), canonical: canonical}
}

func (w wireImage) encode(canonical []byte) []byte {
	if w.original != nil && bytes.Equal(w.canonical, canonical) {
		return bytes.Clone(w.original)
	}
	return canonical
}

type wireField struct {
	number protowire.Number
	value  []byte
	wire   []byte
}

// All defined fields in the envelopes and template messages are length-delimited.
func readField(data []byte, lastKnown protowire.Number) (wireField, []byte, error) {
	num, typ, n := protowire.ConsumeTag(data)
	if n < 0 {
		return wireField{}, nil, protowire.ParseError(n)
	}
	field := wireField{number: num}
	var size int
	if num <= lastKnown {
		if typ != protowire.BytesType {
			return wireField{}, nil, fmt.Errorf("field %d: unexpected protobuf wire type %d", num, typ)
		}
		field.value, size = protowire.ConsumeBytes(data[n:])
	} else {
		size = protowire.ConsumeFieldValue(num, typ, data[n:])
	}
	if size < 0 {
		return wireField{}, nil, protowire.ParseError(size)
	}
	field.wire = data[:n+size]
	return field, data[n+size:], nil
}

func appendString(data []byte, field protowire.Number, value string) []byte {
	if value == "" {
		return data
	}
	return protowire.AppendString(protowire.AppendTag(data, field, protowire.BytesType), value)
}

func appendBytes(data []byte, field protowire.Number, value []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(data, field, protowire.BytesType), value)
}
