package sealrollup

import (
	"fmt"
	"math"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"

	whisper "github.com/go-graphite/go-whisper"
)

func sample(ts int64, value float64) Sample {
	return Sample{Time: ts, Bits: math.Float64bits(value)}
}

func TestSealMatchesClassicWhisper(t *testing.T) {
	const fence = int64(1728000000)
	negativeZero := math.Copysign(0, -1)
	signaling := math.Float64frombits(0xfff000000000001e)
	quiet := math.Float64frombits(0x7ff800000000003a)
	windows := [][]float64{
		{3, -7, 9, 6},               // full window, distinct result for each method
		{negativeZero, 0},           // exact 50% coverage, signed zero
		{quiet, signaling},          // all occupied NaNs
		{math.Inf(1), math.Inf(-1)}, // invalid arithmetic and stable NaN sign
		{12},                        // below 50% coverage
		nil,                         // absence even with XFF zero
	}
	for method := Average; method <= First; method++ {
		for _, xff := range []float32{0, .5, math.Nextafter32(.5, 1), 1} {
			t.Run(fmt.Sprintf("%d/xff=%g", method, xff), func(t *testing.T) {
				cfg := Config{Archives: []Archive{{1, 200}, {4, 100}}, Method: method, XFilesFactor: xff}
				var source []Sample
				for i, values := range windows {
					for j, v := range values {
						source = append(source, sample(fence-40+int64(i*4+j), v))
					}
				}
				got, err := Seal(cfg, fence, [][]Sample{source, nil})
				if err != nil {
					t.Fatal(err)
				}
				want := classicArchives(t, cfg, fence, source)[1]
				if len(got[1]) != len(want) {
					t.Fatalf("got %v, want %v", got[1], want)
				}
				for i, p := range want {
					// Hardware arithmetic in original Whisper can select a
					// different NaN on other architectures. The portable
					// format uses its amd64 bits, asserted separately below.
					same := got[1][i].Bits == p.Bits
					if runtime.GOARCH != "amd64" && (method == Average || method == Sum) {
						same = same || (isNaN(p) && isNaN(got[1][i]))
					}
					if got[1][i].Time != p.Time || !same {
						t.Fatalf("got %+v, want %+v", got[1][i], p)
					}
				}
				slices.Reverse(source)
				again, err := Seal(cfg, fence, [][]Sample{source, nil})
				if err != nil || !slices.Equal(again[0], got[0]) || !slices.Equal(again[1], got[1]) {
					t.Fatalf("reordered input changed seal: %v, %v", again, err)
				}
			})
		}
	}
}

func isNaN(p Sample) bool { return math.IsNaN(math.Float64frombits(p.Bits)) }

// classicArchives uses the original Whisper writer and reads the raw stored
// archive points. Fetch would hide the difference between NaN and absence.
func classicArchives(t *testing.T, cfg Config, now int64, source []Sample) [][]Sample {
	t.Helper()
	var retentions []whisper.Retention
	for _, arc := range cfg.Archives {
		retentions = append(retentions, whisper.NewRetention(int(arc.Step), int(arc.Count)))
	}
	w, err := whisper.CreateWithOptions(filepath.Join(t.TempDir(), "oracle.wsp"), whisper.NewRetentionsNoPointer(retentions),
		whisper.AggregationMethod(cfg.Method), cfg.XFilesFactor, &whisper.Options{
			Sparse: true, Now: func() time.Time { return time.Unix(now, 0) },
		})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	points := make([]*whisper.TimeSeriesPoint, len(source))
	for i, p := range source {
		points[i] = &whisper.TimeSeriesPoint{Time: int(p.Time), Value: math.Float64frombits(p.Bits)}
	}
	if err := w.UpdateMany(points); err != nil {
		t.Fatal(err)
	}
	result := make([][]Sample, len(cfg.Archives))
	for i := range result {
		stored, err := w.ArchivePoints(i)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range stored {
			result[i] = append(result[i], sample(int64(p.Time), p.Value))
		}
	}
	return result
}

func TestSealRetentionLaddersMatchClassicWhisper(t *testing.T) {
	const fence = int64(1728000000)
	for _, shape := range []string{"10s:1d,1m:30d,1h:1y", "1m:14d,30m:2y,1d:10y"} {
		t.Run(shape, func(t *testing.T) {
			cfg := Config{Method: Average, XFilesFactor: .55}
			for _, r := range whisper.MustParseRetentionDefs(shape) {
				cfg.Archives = append(cfg.Archives, Archive{int64(r.SecondsPerPoint()), int64(r.NumberOfPoints())})
			}
			src := make([][]Sample, len(cfg.Archives))
			start := fence - 2*cfg.Archives[len(cfg.Archives)-1].Step
			for i, ts := int64(0), start; ts < fence; i, ts = i+1, ts+cfg.Archives[0].Step {
				if i%5 != 0 {
					src[0] = append(src[0], sample(ts, float64(i%13-6)))
				}
			}
			want := classicArchives(t, cfg, fence, src[0])
			got, err := Seal(cfg, fence, src)
			if err != nil {
				t.Fatal(err)
			}
			for i := range want {
				if len(want[i]) == 0 || !slices.Equal(got[i], want[i]) {
					t.Fatalf("archive %d: got %d cells, want %d with identical bits", i, len(got[i]), len(want[i]))
				}
			}
		})
	}
}

func TestSealPortableNaNBits(t *testing.T) {
	for _, method := range []Method{Average, Sum} {
		c := Config{Archives: []Archive{{1, 20}, {4, 20}}, Method: method, XFilesFactor: .5}
		got, err := Seal(c, 124, [][]Sample{{
			{112, 0xfff0000000000041}, {113, 0x7ff8000000000042},
			{116, 0x7ff8000000000043}, {117, 0xfff0000000000044},
			sample(120, math.Inf(1)), sample(121, math.Inf(-1)), {122, 0x7ff8000000000045},
		}, nil})
		want := []Sample{{112, 0xfff8000000000041}, {116, 0x7ff8000000000043}, {120, 0xfff8000000000000}}
		if err != nil || !slices.Equal(got[1], want) {
			t.Fatalf("method %d: got %x, want %x, err %v", method, got, want, err)
		}
	}
}

func TestSealRetentionLadderAndFence(t *testing.T) {
	cfg := Config{Archives: []Archive{{1, 16}, {4, 16}, {8, 24}}, Method: Sum, XFilesFactor: .5}
	// At 130 the first source window straddles the retention cutoff.
	// At both coarse levels, the window starting at 128 remains open.
	source := [][]Sample{
		{sample(114, -9), sample(115, -9), sample(116, 2), sample(117, 3),
			sample(120, 17), sample(124, 7), sample(127, 11), sample(128, 1), sample(129, 1)},
		{sample(60, -8), sample(68, 20), sample(112, 40), sample(120, 80), sample(128, 160)},
		{sample(56, 23), sample(128, 320), sample(136, 640)},
	}
	want := [][]Sample{
		source[0],
		// New slot 124 supersedes the archived cell at 60.
		{sample(68, 20), sample(112, 40), sample(116, 5), sample(120, 80), sample(124, 18)},
		// The 64–72 window straddles the next level's retention cutoff.
		{sample(56, 23), sample(112, 45), sample(120, 98)},
	}
	got, err := Seal(cfg, 130, source)
	if err != nil {
		t.Fatal(err)
	}
	for i := range want {
		if !slices.Equal(got[i], want[i]) {
			t.Fatalf("archive %d: got %v, want %v", i, got[i], want[i])
		}
	}
	// Both lower intervals ending exactly at the fence become eligible.
	closed, err := Seal(cfg, 136, source)
	if err != nil || !slices.Contains(closed[1], sample(128, 2)) ||
		!slices.Contains(closed[2], sample(128, 2)) {
		t.Fatalf("window ending at the fence: %v, %v", closed, err)
	}
}

func TestSealRejectsInvalidIntervals(t *testing.T) {
	good := Config{Archives: []Archive{{2, 8}, {4, 9}}, Method: Average, XFilesFactor: .5}
	for _, cfg := range []Config{
		{},
		{Archives: []Archive{{0, 8}}, Method: Average},
		{Archives: []Archive{{1, -8}}, Method: Average},
		{Archives: []Archive{{math.MaxInt64, 2}}, Method: Average},
		{Archives: []Archive{{2, 8}, {3, 10}}, Method: Average},
		{Archives: []Archive{{2, 8}, {4, 4}}, Method: Average},
		{Archives: []Archive{{2, 8}, {32, 4}}, Method: Average},
		{Archives: good.Archives, Method: First + 1},
		{Archives: good.Archives, Method: Max, XFilesFactor: float32(math.NaN())},
		{Archives: good.Archives, Method: Min, XFilesFactor: -1},
		{Archives: good.Archives, Method: Sum, XFilesFactor: 1.01},
	} {
		if _, err := Seal(cfg, 40, [][]Sample{nil, nil}); err == nil {
			t.Fatalf("accepted invalid policy %+v", cfg)
		}
	}
	for _, tc := range []struct {
		fence int64
		data  [][]Sample
	}{
		{0, [][]Sample{nil, nil}},
		{math.MaxUint32 + 1, [][]Sample{nil, nil}},
		{40, nil},
		{40, [][]Sample{{sample(19, 3)}, nil}},
		{40, [][]Sample{{sample(0, 3)}, nil}},
		{40, [][]Sample{{sample(math.MaxUint32+1, 3)}, nil}},
		{40, [][]Sample{{sample(18, 3), sample(34, 8)}, nil}},
	} {
		if _, err := Seal(good, tc.fence, tc.data); err == nil {
			t.Fatalf("accepted invalid fence or slots %+v", tc)
		}
	}
}
