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
	return b
}
