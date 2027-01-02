package prom

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/prometheus/prometheus/model/labels"
)

// spec: Range pushdown falls back when rate annotation names would exceed 8 KiB of response headers.
func TestPerfRangeAnnotationBudget(t *testing.T) {
	request := SelectRequest{
		Tenant: "demo", Start: 1, End: 30, Mode: SelectWindow,
		Range: 10, Step: 10, EvalStart: 10, EvalEnd: 30, Func: "increase",
		Matchers:      []Matcher{{Name: labels.MetricName, Value: "demo_.*", Type: "=~"}},
		Aggregate:     AggregateRequest{Op: AggregateSum, Start: 10, End: 30, Step: 10},
		RangeRateInfo: true,
	}
	const limit = 8 << 10
	length := 0
	for len(SelectRangeRateInfoHeader)+4+base64.RawURLEncoding.EncodedLen(length+1) <= limit {
		length++
	}
	for _, size := range []int{length, length + 1} {
		name := "demo_" + strings.Repeat("x", size-len("demo_"))
		input := []SelectSeries{{
			Labels:  labels.FromStrings(labels.MetricName, name),
			Samples: []SelectSample{{Timestamp: 6, Value: 1}, {Timestamp: 8, Value: 2}},
		}}
		rows, result, err := EvaluateSelectRange(t.Context(), request, input)
		if size == length {
			if err != nil || len(rows) != 1 || result == nil || !slices.Equal(result.RateInfoNames, []string{name}) {
				t.Fatalf("rate annotation at the cap did not produce one row with its name: %v", err)
			}
		} else if err != nil || rows != nil || result != nil {
			t.Fatalf("oversized rate annotation did not fall back: %v", err)
		}
	}
}

func TestRangeRateInfoNames(t *testing.T) {
	req := SelectRequest{
		Tenant: "demo", Start: 1, End: 30, Mode: SelectWindow,
		Range: 10, Step: 10, EvalStart: 10, EvalEnd: 30, Func: "increase",
		Matchers:  []Matcher{{Name: labels.MetricName, Value: "demo_.*", Type: "=~"}},
		Aggregate: AggregateRequest{Op: AggregateSum, Start: 10, End: 30, Step: 10},
	}
	points := []SelectSample{{Timestamp: 6, Value: 1}, {Timestamp: 8, Value: 2}}
	raw := []SelectSeries{
		{Labels: labels.FromStrings(labels.MetricName, "demo_a", "id", "1"), Samples: points},
		{Labels: labels.FromStrings(labels.MetricName, "demo_a", "id", "2"), Samples: points},
		{Labels: labels.FromStrings(labels.MetricName, "demo_b", "id", "3"), Samples: points},
		// Two floats exist but no evaluation window contains both.
		{Labels: labels.FromStrings(labels.MetricName, "demo_sparse", "id", "4"), Samples: []SelectSample{{Timestamp: 6}, {Timestamp: 18}}},
		{Labels: labels.FromStrings(labels.MetricName, "demo_x_total", "id", "5"), Samples: points},
	}
	ctx := t.Context()
	before := EncodeSelectRequest(req)
	if rows, result, err := EvaluateSelectRange(ctx, req, raw); err != nil || rows != nil || result != nil {
		t.Fatalf("unhinted request must decline: %v %v %v", rows, result, err)
	}
	req.RangeRateInfo = true
	if got := EncodeSelectRequest(req); !bytes.Equal(got, append(before, 0xe8, 0x01, 0x01)) {
		t.Fatalf("hint changed existing fields: %x", got)
	}
	rows, result, err := EvaluateSelectRange(ctx, req, raw)
	if err != nil || result == nil || !slices.Equal(result.RateInfoNames, []string{"demo_a", "demo_b"}) {
		t.Fatalf("hinted request: %v %v %v", rows, result, err)
	}

	suffixed := slices.Clone(raw)
	for i, row := range suffixed {
		suffixed[i].Labels = labels.FromStrings(labels.MetricName, row.Labels.Get(labels.MetricName)+"_total", "id", row.Labels.Get("id"))
	}
	legacy := req
	legacy.RangeRateInfo = false
	want, _, err := EvaluateSelectRange(ctx, legacy, suffixed)
	if err != nil || len(rows) != 1 || len(want) != 1 || !slices.EqualFunc(rows[0].Samples, want[0].Samples, sameRangePoint) ||
		!slices.Equal(rows[0].RangeOrder, want[0].RangeOrder) {
		t.Fatalf("hint changed grouped values: %v, want %v (%v)", rows, want, err)
	}

	key := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	pub := hex.EncodeToString(key.Public().(ed25519.PublicKey))
	result.Signature, err = SignSelectRangeResult(ctx, req, rows, *result, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateSelectRangeResult(ctx, req, rows, *result, pub); err != nil {
		t.Fatal(err)
	}
	for _, names := range [][]string{nil, {"demo_a", "demo_c"}, {"demo_b", "demo_a"}, {"demo_a", "demo_a"}} {
		altered := *result
		altered.RateInfoNames = names
		if err := ValidateSelectRangeResult(ctx, req, rows, altered, pub); !errors.Is(err, ErrSelectRangeSignature) {
			t.Fatalf("altered names %v: got %v, want invalid signature", names, err)
		}
	}

	for _, bad := range []SelectSeries{
		{Labels: labels.FromStrings("id", "1"), Samples: points},
		{Labels: raw[0].Labels, Samples: []SelectSample{{Timestamp: 6, Value: 1}, {Timestamp: 8, Histogram: &histogramwire.Histogram{}}}},
	} {
		if rows, result, err := EvaluateSelectRange(ctx, req, []SelectSeries{bad}); err != nil || rows != nil || result != nil {
			t.Fatalf("uncertain input must decline: %v %v %v", rows, result, err)
		}
	}
}
