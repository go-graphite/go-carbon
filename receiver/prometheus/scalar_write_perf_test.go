package prometheus

import (
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/common/model"
)

// spec: A scalar remote write reuses the 2 validated label-name slots at the same sorted positions.
func TestPerfScalarWriteReusesNameValidation(t *testing.T) {
	input := []prom.Label{{Name: "__name__", Value: "metric"}, {Name: "zone.name", Value: "west"}}
	bounds := writeLabelBounds{names: 4, nameLength: 1024, valueLength: 2048}
	var known [2]string
	if _, err := validateWriteSeriesLabels(input, bounds, model.UTF8Validation, known[:]); err != nil {
		t.Fatal(err)
	}
	if known != [2]string{"__name__", "zone.name"} {
		t.Fatalf("validated names = %v", known)
	}
	if _, err := validateWriteSeriesLabels(input, bounds, model.LegacyValidation, nil); err == nil {
		t.Fatal("fixture must detect a fresh validation of the second name")
	}
	input[1].Value = "east"
	if _, err := validateWriteSeriesLabels(input, bounds, model.LegacyValidation, known[:]); err != nil {
		t.Fatalf("did not reuse same-position validated name: %v", err)
	}
}

// spec: After 16 scalar series, copying the next sample into a request-owned point span takes 0 heap allocations.
func TestPerfScalarWriteOwnedSampleSpan(t *testing.T) {
	collector := newWriteCollector("one", time.Unix(100, 0), 10, false, nil)
	collector.batch = make([]prom.WriteSeries, 16)
	collector.pointBlock = make([]points.Point, 256)
	sample := []points.Point{{Timestamp: 1, Value: 1}}
	var out []points.Point
	if got := testing.AllocsPerRun(20, func() { out = collector.copyPoints(sample) }); got != 0 {
		t.Fatalf("sample span copy allocated %g times", got)
	}
	if len(out) != 1 || cap(out) != 1 || &out[0] == &sample[0] || out[0] != sample[0] {
		t.Fatalf("copy did not return an isolated, capacity-limited span: %v", out)
	}
}
