package v2daemon

import (
	"errors"
	"math"

	"github.com/go-graphite/go-carbon/internal/prom"

	"google.golang.org/protobuf/encoding/protowire"
)

// The journal's auxiliary tail is protobuf. Older readers ignore this field
// while still replaying the sample entries and ordinary auxiliary fields.
const promJournalLateField protowire.Number = 1001

func (r *promJournalReplay) readLate(raw []byte) error {
	for len(raw) != 0 {
		num, typ, tag := protowire.ConsumeTag(raw)
		if tag < 0 {
			return protowire.ParseError(tag)
		}
		raw = raw[tag:]
		if num != promJournalLateField {
			n := protowire.ConsumeFieldValue(num, typ, raw)
			if n < 0 {
				return protowire.ParseError(n)
			}
			raw = raw[n:]
			continue
		}
		data, n := protowire.ConsumeBytes(raw)
		if typ != protowire.BytesType || n < 0 {
			return errors.New("invalid Prometheus journal late sample field")
		}
		raw = raw[n:]
		ordinal, m := protowire.ConsumeVarint(data)
		if m < 0 || m == len(data) || ordinal > math.MaxInt || !r.late[int(ordinal)].Empty() {
			return errors.New("invalid Prometheus journal late sample row")
		}
		var times prom.LateSamples
		for data = data[m:]; len(data) != 0; {
			t, m := protowire.ConsumeVarint(data)
			if m < 0 {
				return protowire.ParseError(m)
			}
			times.Append(protowire.DecodeZigZag(t))
			data = data[m:]
		}
		if r.late == nil {
			r.late = make(map[int]prom.LateSamples)
		}
		r.late[int(ordinal)] = times
	}
	return nil
}
