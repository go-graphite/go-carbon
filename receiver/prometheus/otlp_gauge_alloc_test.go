package prometheus

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"math"
	"net/http"
	"testing"
	"testing/iotest"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// spec: The direct OTLP gauge decoder groups 420 points with reordered attributes into 140 series without falling back to the generic converter.
func TestPerfOTLPGaugeGroupingWithReorderedAttributes(t *testing.T) {
	req := otlpFixture(t, "gauge")
	res := req.Metrics().ResourceMetrics().At(0)
	res.Resource().Attributes().PutStr("service.name", "collector")
	res.Resource().Attributes().PutStr("service.instance.id", "worker")
	dps := res.ScopeMetrics().At(0).Metrics().At(0).Gauge().DataPoints()
	dps.RemoveIf(func(_ pmetric.NumberDataPoint) bool { return true })

	// Revisit the same series with reversed attribute order and different
	// samples, with enough distinct series to cross allocation block boundaries.
	for pass := range 3 {
		for i := range 140 {
			point := dps.AppendEmpty()
			point.SetTimestamp(pcommon.Timestamp(1_800_000_000_000_000_000 + int64(pass)*1_000_000))
			point.SetDoubleValue(math.Float64frombits(0x8000000000000000 + uint64(pass)))
			attrs := point.Attributes()
			instance := fmt.Sprint(i)
			if pass == 1 {
				attrs.PutStr("zone", "east")
				attrs.PutStr("stable.value", "same")
				attrs.PutStr("worker.id", instance)
			} else {
				attrs.PutStr("worker.id", instance)
				attrs.PutStr("stable.value", "same")
				attrs.PutStr("zone", "east")
			}
		}
	}
	body, err := req.MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	settings, err := (OTLPOptions{}).settings(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	app, ok := decodeOTLPGauges(context.Background(), body, settings)
	if !ok || len(app.gauges) != 140 {
		t.Fatalf("direct decode: ok=%v series=%d, want 140", ok, len(app.gauges))
	}
	compareOTLPReceivers(t, body, otlpProtobuf, "", OTLPOptions{})

	// A literal raw spelling and a normalized spelling can refer to the
	// same Prometheus name. Preserve the converter's collision handling.
	dps.At(0).Attributes().PutStr("worker_id", "collision")
	body, err = req.MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := decodeOTLPGauges(context.Background(), body, settings); ok {
		t.Fatal("expected a normalized label collision to use the converter")
	}
	compareOTLPReceivers(t, body, otlpProtobuf, "", OTLPOptions{})
}

func TestOTLPGaugeSeriesHashCollision(t *testing.T) {
	labels := []prom.Label{{Name: prom.NameLabel, Value: "metric"}}
	d := otlpGaugeDecoder{labels: labels, seed: maphash.MakeSeed(), series: make(map[uint64]int)}
	// Occupy this hash's first slot with an unequal label set.
	if !d.addPoint(points.Point{}) {
		t.Fatal("failed to set up collision")
	}
	d.app.gauges[0] = otlpGaugeSeries{labels: []prom.Label{{Name: prom.NameLabel, Value: "other"}}}
	before := points.Point{Timestamp: 1, Value: 7}
	after := points.Point{Timestamp: 2, Value: 9}
	if !d.addPoint(before) || !d.addPoint(after) {
		t.Fatal("failed to append gauge points")
	}
	if len(d.app.gauges) != 2 || len(d.app.gauges[0].data) != 0 {
		t.Fatal("merged series with unequal labels")
	}
	data := d.app.gauges[1].data
	if len(data) != 2 || data[0] != before || data[1] != after {
		t.Fatalf("incorrect samples after collision: %v", data)
	}
}

func TestOTLPKnownLengthBodyRead(t *testing.T) {
	body := bytes.Repeat([]byte{0x42}, 64<<10)
	broken := errors.New("body reader failed")
	for _, tc := range []struct {
		name    string
		reader  io.Reader
		limit   int64
		wantErr error
	}{
		{name: "exact limit", reader: iotest.DataErrReader(bytes.NewReader(body)), limit: int64(len(body))},
		{name: "too large", reader: io.MultiReader(bytes.NewReader(body), bytes.NewReader([]byte{1})), limit: int64(len(body)), wantErr: &http.MaxBytesError{}},
		{name: "read error", reader: io.MultiReader(bytes.NewReader(body), iotest.ErrReader(broken)), limit: int64(len(body) + 1), wantErr: broken},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &http.Request{Body: io.NopCloser(tc.reader), ContentLength: int64(len(body))}
			got, err := readOTLPBody(nil, req, otlpProtobuf, "", tc.limit, nil)
			var tooLarge *http.MaxBytesError
			switch tc.wantErr.(type) {
			case *http.MaxBytesError:
				if !errors.As(err, &tooLarge) || tooLarge.Limit != tc.limit {
					t.Fatalf("expected limit error for %d bytes, got %v", tc.limit, err)
				}
			default:
				if !errors.Is(err, tc.wantErr) || !bytes.Equal(got, body) {
					t.Fatalf("read returned %d bytes, %v", len(got), err)
				}
			}
		})
	}
}
