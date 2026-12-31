package v2part

import (
	"bytes"
	"errors"
	"math"
	"testing"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
)

func TestDenseCorrectionFlags(t *testing.T) {
	tests := []struct {
		name    string
		count   int
		flags   []byte
		want    uint32
		summary bool
	}{
		{name: "dense", count: 16, flags: []byte{0xff, 0xff}, want: 0xffff},
		{name: "sparse", count: 19, flags: []byte{0x41, 0, 0x04}, want: 1<<0 | 1<<6 | 1<<18},
		{name: "zero", count: 19, flags: []byte{0, 0, 0}},
		{name: "summary", count: 19, flags: []byte{0x41, 0, 0x04}, want: 1<<0 | 1<<6 | 1<<18, summary: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			run := []byte{'G', 'C', 'D', 1, denseAligned | denseInteger}
			if tt.summary {
				run[4] |= denseExtended
				run = append(run, extOrderMaximum)
			}
			run = append(run, byte(tt.count))
			run = append(run, bytes.Repeat([]byte{1}, tt.count)...) // slots start at 1
			run = append(run, 100, 1)                               // aligned timestamp base and step
			run = append(run, 7)                                    // first exact order or the summary maximum
			if !tt.summary {
				run = append(run, make([]byte, tt.count-1)...) // XOR deltas preserve order 7
			}
			run = append(run, tt.flags...)
			run = append(run, bytes.Repeat([]byte{2}, tt.count)...) // signed value deltas of 1

			scratch := make([]sealrollup.Record, tt.count)
			for i := range scratch {
				scratch[i].Correction = true
			}
			got, err := DecodeRecordsInto(scratch[:0], 2, 1, run)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != tt.count || &got[0] != &scratch[0] {
				t.Fatal("decode did not reuse the provided record storage")
			}
			for i, r := range got {
				want := sealrollup.Record{
					Delta: sealrollup.Delta{
						Archive: 2,
						Slot:    int64(i + 1),
						Order:   7,
						Sample:  sealrollup.Sample{Time: int64(100 + i), Sequence: 7, Bits: math.Float64bits(float64(i + 1))},
					},
					Correction: tt.want&(1<<i) != 0,
				}
				if r != want {
					t.Fatalf("record %d: got %+v, want %+v", i, r, want)
				}
			}
		})
	}
}

func TestDenseCorrectionFlagsMalformed(t *testing.T) {
	// Nine aligned records require two flag bytes and one legacy integer
	// delta per record. Only bit 0 of the second flag byte is valid.
	run := []byte{'G', 'C', 'D', 1, denseAligned | denseInteger, 9,
		1, 1, 1, 1, 1, 1, 1, 1, 1, // slots
		100, 1, // timestamps
		7, 0, 0, 0, 0, 0, 0, 0, 0, // orders
	}
	flagOffset := len(run)
	run = append(run, 0, 1)
	run = append(run, make([]byte, 9)...)
	if _, err := DecodeRecordsInto(nil, 2, 1, run); err != nil {
		t.Fatalf("valid padded run: %v", err)
	}
	badPadding := bytes.Clone(run)
	badPadding[flagOffset+1] |= 0x02
	for _, tt := range []struct {
		name string
		run  []byte
	}{
		{"nonzero padding", badPadding},
		{"short flags", run[:flagOffset+1]},
		{"short values", run[:len(run)-1]},
		{"trailing byte", append(bytes.Clone(run), 0)},
	} {
		if _, err := DecodeRecordsInto(nil, 2, 1, tt.run); !errors.Is(err, errInvalidDenseRun) {
			t.Errorf("%s: got %v, want %v", tt.name, err, errInvalidDenseRun)
		}
	}
}
