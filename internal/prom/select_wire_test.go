package prom

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/go-graphite/go-carbon/histogramwire"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"google.golang.org/protobuf/encoding/protowire"
)

// These are the v1 request and packed response bytes exercised by the
// CarbonAPI client.
func TestSelectV1Wire(t *testing.T) {
	in, err := hex.DecodeString("0801120464656d6f1a270a085f5f6e616d655f5f121864656d6f5f74656d70657261747572655f63656c736975731a013d20d9dd2a28b8853d")
	if err != nil {
		t.Fatal(err)
	}
	want := SelectRequest{
		Tenant: "demo", Start: 700121, End: 1000120,
		Matchers: []Matcher{{Name: NameLabel, Value: "demo_temperature_celsius", Type: "="}},
	}
	if req, err := DecodeSelectRequest(in); err != nil || !reflect.DeepEqual(req, want) {
		t.Fatalf("request = %+v, %v, want %+v", req, err, want)
	}
	for _, bad := range [][]byte{nil, {8, 2}, {8, 1, 18, 3}, {8, 1, 48, 1}, {8, 1, 26, 2, 8, 1}} {
		if _, err := DecodeSelectRequest(bad); err == nil {
			t.Errorf("accepted malformed select request %x", bad)
		}
	}

	rows := []SelectSeries{{
		Labels:  labels.FromStrings(NameLabel, "demo_temperature_celsius"),
		Samples: []SelectSample{{Timestamp: 0, Value: 1.25}, {Timestamp: 1, Value: 3.5}},
	}}
	if err := ValidateSelectResponse(t.Context(), rows); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := WriteSelectResponse(t.Context(), &out, rows); err != nil {
		t.Fatal(err)
	}
	const wantHex = "0801123c0a240a085f5f6e616d655f5f121864656d6f5f74656d70657261747572655f63656c736975731a0200022210000000000000f43f0000000000000c40"
	if got := hex.EncodeToString(out.Bytes()); got != wantHex {
		t.Fatalf("response %s, want %s", got, wantHex)
	}
	rows[0].Samples[1].Histogram = new(histogramwire.Histogram)
	if err := ValidateSelectResponse(t.Context(), rows); !errors.Is(err, ErrUnsupportedValue) {
		t.Fatalf("validation with native histogram = %v", err)
	}
}

func TestSelectRequestWindowVersion(t *testing.T) {
	want := SelectRequest{
		Tenant: "demo", Start: -900, End: 315, Mode: publicprom.SelectWindow,
		EvalStart: -200, EvalEnd: 310, Range: 301, Step: 37, Func: "count_over_time",
		Matchers: []Matcher{{Name: NameLabel, Value: "demo_temperature_celsius", Type: "="}},
	}
	body := publicprom.EncodeSelectRequest(want)
	if got, err := DecodeSelectRequest(body); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("window request = %+v, %v, want %+v", got, err, want)
	}
	historical := append(bytes.Clone(body), 48, 0)
	if got, err := DecodeSelectRequest(historical); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("zero reserved limit: %+v, %v", got, err)
	}
	legacy := bytes.Clone(body)
	legacy[1] = 1
	invalidBounds := want
	invalidBounds.EvalEnd = want.End + 1
	for _, bad := range [][]byte{legacy, {8, 4}, publicprom.EncodeSelectRequest(invalidBounds),
		append(bytes.Clone(body), 48, 1), {8, 1, 90, 0}} {
		if _, err := DecodeSelectRequest(bad); err == nil {
			t.Errorf("accepted invalid request %x", bad)
		}
	}
}

// spec: Decoding a Prometheus Select request with 8 matchers takes at most 12 heap allocations.
func TestPerfSelectRequestAllocations(t *testing.T) {
	want := SelectRequest{Tenant: "demo", Start: 0, End: 64, Mode: publicprom.SelectWindow,
		EvalStart: 32, EvalEnd: 64, Range: 16, Step: 1, Func: "count_over_time"}
	for index := range 8 {
		want.Matchers = append(want.Matchers, Matcher{Name: "room", Value: fmt.Sprint(index), Type: "!="})
	}
	body := publicprom.EncodeSelectRequest(want)
	got, err := DecodeSelectRequest(body)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("decoded request %+v, error %v", got, err)
	}
	if allocs := testing.AllocsPerRun(30, func() { _, _ = DecodeSelectRequest(body) }); allocs > 12 {
		t.Fatalf("request decoding took %.0f allocations, want at most 12", allocs)
	}
}

func TestDecodeSelectRequestFieldOrderAndOwnership(t *testing.T) {
	for _, size := range []int{0, 1, 4, 5, 12} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			want := SelectRequest{
				Tenant: "demo", Start: -900, End: 315, Mode: publicprom.SelectWindow,
				EvalStart: -200, EvalEnd: 310, Range: 301, Step: 37, Func: "count_over_time",
				Aggregate: publicprom.AggregateRequest{Op: publicprom.AggregateSum, Grouping: []string{"zone", "room"}},
			}
			for i := range size {
				want.Matchers = append(want.Matchers, Matcher{Name: "room", Value: fmt.Sprint(i), Type: "!="})
			}
			canonical := publicprom.EncodeSelectRequest(want)
			// A repeated field can be interleaved with other fields. The
			// version can also appear after the first window field.
			body := protowire.AppendVarint(protowire.AppendTag(nil, 9, protowire.VarintType), 1)
			fields := 0
			err := walkSelectWire(canonical, func(n protowire.Number, typ protowire.Type, data []byte, v uint64) error {
				body = protowire.AppendTag(body, n, typ)
				if typ == protowire.BytesType {
					body = protowire.AppendBytes(body, data)
				} else {
					body = protowire.AppendVarint(body, v)
				}
				if n == 3 {
					fields++
					body = protowire.AppendVarint(protowire.AppendTag(body, 7, protowire.VarintType), 0)
				}
				return nil
			})
			if err != nil || fields != size {
				t.Fatalf("reorder %d fields: %v", fields, err)
			}
			for _, wire := range [][]byte{canonical, body} {
				got, err := DecodeSelectRequest(wire)
				clear(wire)
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("decoded = %+v, %v, want %+v", got, err, want)
				}
			}
		})
	}
}
