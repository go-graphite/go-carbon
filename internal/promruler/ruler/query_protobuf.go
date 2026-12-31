package ruler

import (
	"errors"
	"fmt"
	"math"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"google.golang.org/protobuf/encoding/protowire"
)

const queryProtobufMediaType = "application/vnd.mimir.queryresponse+protobuf"

// CarbonAPI serves the public Mimir QueryResponse schema. A ruler only
// evaluates instant queries, whose result is a scalar or a vector.
func decodeQueryProtobuf(data []byte) (promql.Vector, error) {
	var (
		status  uint64
		message string
		result  protoField
	)
	if err := walkQueryFields(data, func(f protoField) error {
		switch f.number {
		case 1:
			if err := f.require(protowire.VarintType); err != nil {
				return err
			}
			status = f.value
		case 3:
			if err := f.require(protowire.BytesType); err != nil {
				return err
			}
			message = string(f.bytes)
		case 4, 5, 6, 7:
			if result.number != 0 {
				return errors.New("multiple query protobuf results")
			}
			if err := f.require(protowire.BytesType); err != nil {
				return err
			}
			result = f
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if status != 1 {
		return nil, fmt.Errorf("rule query protobuf failed (status %d): %s", status, message)
	}
	switch result.number {
	case 5:
		var vector promql.Vector
		err := walkQueryFields(result.bytes, func(f protoField) error {
			if f.number != 1 && f.number != 2 {
				return nil
			}
			if err := f.require(protowire.BytesType); err != nil {
				return err
			}
			sample, err := decodeQuerySample(f.bytes, false, f.number == 2)
			if err != nil {
				return err
			}
			vector = append(vector, sample)
			return nil
		})
		if err != nil {
			return nil, err
		}
		return vector, nil
	case 6:
		sample, err := decodeQuerySample(result.bytes, true, false)
		if err != nil {
			return nil, err
		}
		return promql.Vector{sample}, nil
	default:
		return nil, fmt.Errorf("unsupported rule query protobuf result field %d", result.number)
	}
}

func decodeQuerySample(data []byte, scalar, isHistogram bool) (promql.Sample, error) {
	var sample promql.Sample
	var metric labels.ScratchBuilder
	var name string
	var haveName bool
	err := walkQueryFields(data, func(f protoField) error {
		number := f.number
		if scalar {
			number++ // Scalar has the same value and timestamp fields, without labels.
		}
		switch number {
		case 1:
			if err := f.require(protowire.BytesType); err != nil {
				return err
			}
			if haveName {
				metric.Add(name, string(f.bytes))
			} else {
				name = string(f.bytes)
			}
			haveName = !haveName
		case 2:
			if !isHistogram {
				if err := f.require(protowire.Fixed64Type); err != nil {
					return err
				}
				sample.F = math.Float64frombits(f.value)
				return nil
			}
			if sample.H != nil {
				return errors.New("repeated query protobuf histogram")
			}
			if err := f.require(protowire.BytesType); err != nil {
				return err
			}
			h, err := decodeQueryHistogram(f.bytes)
			if err != nil {
				return err
			}
			sample.H = h.Float
		case 3:
			if err := f.require(protowire.VarintType); err != nil {
				return err
			}
			sample.T = int64(f.value)
		}
		return nil
	})
	if err != nil {
		return promql.Sample{}, err
	}
	if haveName || isHistogram && sample.H == nil {
		return promql.Sample{}, errors.New("incomplete query protobuf sample")
	}
	if !scalar {
		metric.Sort()
		sample.Metric = metric.Labels()
		if name, duplicate := sample.Metric.HasDuplicateLabelNames(); duplicate {
			return promql.Sample{}, fmt.Errorf("repeated query protobuf label %q", name)
		}
	}
	return sample, nil
}

func decodeQueryHistogram(data []byte) (histogramwire.Histogram, error) {
	// Query histograms always have floating-point counts. The query schema
	// permits omitting a +0 count, whereas the remote-write codec uses the
	// count tag to choose between the integer and float representations.
	var haveCount bool
	err := walkQueryFields(data, func(f protoField) error {
		haveCount = haveCount || f.number == 1 || f.number == 2
		return nil
	})
	var out histogramwire.Histogram
	if err != nil {
		return out, err
	}
	if !haveCount {
		data = append([]byte{0x11, 0, 0, 0, 0, 0, 0, 0, 0}, data...)
	}
	if err := out.Unmarshal(data); err != nil {
		return out, fmt.Errorf("decode query protobuf histogram: %w", err)
	}
	if out.Float == nil {
		return out, errors.New("query protobuf histogram must have a float count")
	}
	return out, nil
}

type protoField struct {
	number protowire.Number
	wire   protowire.Type
	bytes  []byte
	value  uint64
}

func (f protoField) require(want protowire.Type) error {
	if f.wire != want {
		return fmt.Errorf("query protobuf field %d has wire type %d, want %d", f.number, f.wire, want)
	}
	return nil
}

func walkQueryFields(data []byte, visit func(protoField) error) error {
	for len(data) > 0 {
		number, wire, n := protowire.ConsumeTag(data)
		if n < 0 {
			return protowire.ParseError(n)
		}
		data = data[n:]
		f := protoField{number: number, wire: wire}
		switch wire {
		case protowire.VarintType:
			f.value, n = protowire.ConsumeVarint(data)
		case protowire.Fixed64Type:
			f.value, n = protowire.ConsumeFixed64(data)
		case protowire.BytesType:
			f.bytes, n = protowire.ConsumeBytes(data)
		default:
			n = protowire.ConsumeFieldValue(number, wire, data)
		}
		if n < 0 {
			return protowire.ParseError(n)
		}
		if err := visit(f); err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}
