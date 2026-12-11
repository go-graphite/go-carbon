package prom

import "google.golang.org/protobuf/encoding/protowire"

const SelectWindowVersion = 4

// EncodeSelectRequest encodes the request used by both Select entry points.
// Only send a nonzero Mode to a peer advertising ReadWindows.
func EncodeSelectRequest(r SelectRequest) []byte {
	integer := func(b []byte, n protowire.Number, v int64) []byte {
		return protowire.AppendVarint(protowire.AppendTag(b, n, protowire.VarintType), uint64(v))
	}
	str := func(b []byte, n protowire.Number, v string) []byte {
		return protowire.AppendString(protowire.AppendTag(b, n, protowire.BytesType), v)
	}
	version := int64(1)
	if r.Mode != 0 {
		version = SelectWindowVersion
	}
	b := str(integer(nil, 1, version), 2, r.Tenant)
	for _, m := range r.Matchers {
		entry := str(str(str(nil, 1, m.Name), 2, m.Value), 3, m.Type)
		b = protowire.AppendBytes(protowire.AppendTag(b, 3, protowire.BytesType), entry)
	}
	b = integer(integer(b, 4, r.Start), 5, r.End)
	if r.LabelsOnly {
		b = integer(b, 7, 1)
	}
	if r.Label != "" {
		b = str(b, 8, r.Label)
	}
	if r.Mode != 0 {
		b = integer(integer(b, 9, r.Step), 10, r.Range)
		if r.Func != "" {
			b = str(b, 11, r.Func)
		}
		b = integer(integer(b, 12, r.Lookback), 13, int64(r.Mode))
		b = integer(integer(b, 14, r.EvalStart), 15, r.EvalEnd)
	}
	for _, name := range r.JoinLabels {
		b = str(b, 17, name)
	}
	for _, key := range r.JoinKeys {
		b = str(b, 18, key)
	}
	if r.JoinSeriesLimit != 0 {
		b = integer(b, 19, int64(r.JoinSeriesLimit))
	}
	if r.JoinPeer {
		b = integer(b, 20, 1)
	}
	if a := r.Aggregate; a.Op != AggregateNone {
		b = integer(b, 21, int64(a.Op))
		for _, name := range a.Grouping {
			b = str(b, 22, name)
		}
		if a.Without {
			b = integer(b, 23, 1)
		}
		b = integer(integer(b, 24, a.Start), 25, a.End)
		b = integer(integer(b, 26, a.Step), 27, a.Lookback)
		if a.MQEOrder {
			b = integer(b, 28, 1)
		}
	}
	if r.RangeRateInfo {
		b = integer(b, 29, 1)
	}
	return b
}
