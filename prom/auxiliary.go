package prom

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
)

// AuxiliaryRequest uses a separate endpoint and version from sample selection.
// Responses are remote-write v1 WriteRequests containing only exemplars or metadata.
type AuxiliaryRequest struct {
	Version               int    `json:"version"`
	Tenant                string `json:"tenant"`
	Start, End            int64
	Matchers              [][]Matcher
	Metric                string
	Limit, LimitPerMetric int32
}

func DecodeAuxiliaryRequest(b []byte) (AuxiliaryRequest, error) {
	var r AuxiliaryRequest
	if err := json.Unmarshal(b, &r); err != nil {
		return r, err
	}
	if r.Version != 1 || strings.TrimSpace(r.Tenant) == "" || !utf8.ValidString(r.Tenant) || strings.Contains(r.Tenant, "|") || r.End < r.Start {
		return r, errors.New("prom: invalid auxiliary request")
	}
	for _, ms := range r.Matchers {
		for _, m := range ms {
			if _, err := m.Compile(); err != nil {
				return r, err
			}
		}
	}
	return r, nil
}

// AuxiliaryBatch never enters the point cache or sample run encodings.
type AuxiliaryBatch struct {
	Series   []ExemplarSeries
	Metadata []MetricMetadata
}

func (b AuxiliaryBatch) Empty() bool {
	return len(b.Series) == 0 && len(b.Metadata) == 0
}

// Label is an inline Prometheus label in the auxiliary wire format.
type Label struct {
	Name, Value string
}

type ExemplarSeries struct {
	Labels    []Label
	Exemplars []Exemplar
}
type Exemplar struct {
	Labels    []Label
	Value     float64
	Timestamp int64
}
type MetricMetadata struct {
	Type                         int32
	MetricFamilyName, Help, Unit string
}

var metadataTypes = [...]string{"unknown", "counter", "gauge", "histogram", "gaugehistogram", "summary", "info", "stateset"}

func MetadataTypeName(t int32) string {
	if t < 0 || int(t) >= len(metadataTypes) {
		return metadataTypes[0]
	}
	return metadataTypes[t]
}

func MetadataTypeNumber(t string) int32 {
	for i, v := range metadataTypes {
		if v == t {
			return int32(i)
		}
	}
	return 0
}
func decodeAuxiliaryLabel(b []byte, l *Label) error {
	return walkWire(b, func(n protowire.Number, t protowire.Type, p []byte, _ uint64) error {
		if n != 1 && n != 2 {
			return nil
		}
		if err := requireType(t, protowire.BytesType); err != nil {
			return err
		}
		if n == 1 {
			l.Name = string(p)
		} else {
			l.Value = string(p)
		}
		return nil
	})
}
func decodeMetadata(b []byte, m *MetricMetadata) error {
	return walkWire(b, func(n protowire.Number, t protowire.Type, p []byte, v uint64) error {
		switch n {
		case 1:
			if err := requireType(t, protowire.VarintType); err != nil {
				return err
			}
			m.Type = int32(v)
		case 2, 4, 5:
			if err := requireType(t, protowire.BytesType); err != nil {
				return err
			}
			switch n {
			case 2:
				m.MetricFamilyName = string(p)
			case 4:
				m.Help = string(p)
			case 5:
				m.Unit = string(p)
			}
		}
		return nil
	})
}
func decodeExemplar(b []byte, e *Exemplar) error {
	return walkWire(b, func(n protowire.Number, t protowire.Type, p []byte, v uint64) error {
		switch n {
		case 1:
			if err := requireType(t, protowire.BytesType); err != nil {
				return err
			}
			var l Label
			if err := decodeAuxiliaryLabel(p, &l); err != nil {
				return err
			}
			e.Labels = append(e.Labels, l)
		case 2:
			if err := requireType(t, protowire.Fixed64Type); err != nil {
				return err
			}
			e.Value = math.Float64frombits(v)
		case 3:
			if err := requireType(t, protowire.VarintType); err != nil {
				return err
			}
			e.Timestamp = int64(v)
		}
		return nil
	})
}
func encodeAuxiliaryLabels(b []byte, ls []Label) []byte {
	for _, l := range ls {
		b = wireMessage(b, 1, wireString(wireString(nil, 1, l.Name), 2, l.Value))
	}
	return b
}
func encodeMetadata(m MetricMetadata) []byte {
	b := wireInt(nil, 1, uint64(m.Type))
	b = wireString(b, 2, m.MetricFamilyName)
	b = wireString(b, 4, m.Help)
	return wireString(b, 5, m.Unit)
}

// DecodeAuxiliary decodes an auxiliary-only WriteRequest. It owns the decoded
// strings so callers can reuse the input buffer.
func DecodeAuxiliary(b []byte) (AuxiliaryBatch, error) {
	var out AuxiliaryBatch
	err := walkWire(b, func(n protowire.Number, t protowire.Type, p []byte, _ uint64) error {
		switch n {
		case 1:
			if err := requireType(t, protowire.BytesType); err != nil {
				return err
			}
			var ts ExemplarSeries
			if err := walkWire(p, func(n protowire.Number, t protowire.Type, v []byte, _ uint64) error {
				switch n {
				case 1:
					if err := requireType(t, protowire.BytesType); err != nil {
						return err
					}
					var l Label
					if err := decodeAuxiliaryLabel(v, &l); err != nil {
						return err
					}
					ts.Labels = append(ts.Labels, l)
				case 3:
					if err := requireType(t, protowire.BytesType); err != nil {
						return err
					}
					var e Exemplar
					if err := decodeExemplar(v, &e); err != nil {
						return err
					}
					ts.Exemplars = append(ts.Exemplars, e)
				}
				return nil
			}); err != nil {
				return err
			}
			if len(ts.Exemplars) == 0 {
				return errors.New("prom: empty auxiliary series")
			}
			out.Series = append(out.Series, ts)
		case 3:
			if err := requireType(t, protowire.BytesType); err != nil {
				return err
			}
			var m MetricMetadata
			if err := decodeMetadata(p, &m); err != nil {
				return err
			}
			out.Metadata = append(out.Metadata, m)
		}
		return nil
	})
	return out, err
}

// AppendAuxiliary uses the remote-write v1 WriteRequest schema.
func AppendAuxiliary(b []byte, r AuxiliaryBatch) []byte {
	for _, ts := range r.Series {
		p := encodeAuxiliaryLabels(nil, ts.Labels)
		for _, e := range ts.Exemplars {
			v := encodeAuxiliaryLabels(nil, e.Labels)
			v = protowire.AppendTag(v, 2, protowire.Fixed64Type)
			v = protowire.AppendFixed64(v, math.Float64bits(e.Value))
			v = wireInt(v, 3, uint64(e.Timestamp))
			p = wireMessage(p, 3, v)
		}
		b = wireMessage(b, 1, p)
	}
	for _, m := range r.Metadata {
		b = wireMessage(b, 3, encodeMetadata(m))
	}
	return b
}

func wireString(b []byte, n protowire.Number, s string) []byte {
	b = protowire.AppendTag(b, n, protowire.BytesType)
	return protowire.AppendString(b, s)
}
func wireInt(b []byte, n protowire.Number, v uint64) []byte {
	b = protowire.AppendTag(b, n, protowire.VarintType)
	return protowire.AppendVarint(b, v)
}
func wireMessage(b []byte, n protowire.Number, v []byte) []byte {
	b = protowire.AppendTag(b, n, protowire.BytesType)
	return protowire.AppendBytes(b, v)
}

// walkWire validates field types at each known field; unknown fields are skipped.
func walkWire(b []byte, fn func(protowire.Number, protowire.Type, []byte, uint64) error) error {
	for len(b) > 0 {
		n, t, k := protowire.ConsumeTag(b)
		if k < 0 {
			return protowire.ParseError(k)
		}
		b = b[k:]
		var data []byte
		var v uint64
		switch t {
		case protowire.BytesType:
			data, k = protowire.ConsumeBytes(b)
		case protowire.VarintType:
			v, k = protowire.ConsumeVarint(b)
		case protowire.Fixed64Type:
			v, k = protowire.ConsumeFixed64(b)
		default:
			k = protowire.ConsumeFieldValue(n, t, b)
		}
		if k < 0 {
			return protowire.ParseError(k)
		}
		if err := fn(n, t, data, v); err != nil {
			return err
		}
		b = b[k:]
	}
	return nil
}
func requireType(got, want protowire.Type) error {
	if got != want {
		return errors.New("prom: wrong wire type")
	}
	return nil
}
