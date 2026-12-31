package prometheus

import (
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestRemoteWriteRuleSource(t *testing.T) {
	for _, source := range []uint64{0, 1, 2} {
		raw := protowire.AppendVarint(protowire.AppendTag(nil, 2, protowire.VarintType), source)
		rule := false
		if err := decodeWrite(raw, true, false, &rule, func([]prom.Label, []points.Point) error { return nil }); err != nil || rule != (source == 1) {
			t.Fatalf("float source %d: rule = %v, error = %v", source, rule, err)
		}
		var collector writeSeriesCollector
		var aux publicprom.AuxiliaryBatch
		if err := decodeTypedWriteV1(raw, &collector, &aux, false); err != nil || collector.rule != (source == 1) {
			t.Fatalf("typed source %d: rule = %v, error = %v", source, collector.rule, err)
		}
	}
}
