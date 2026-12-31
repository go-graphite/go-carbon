//go:build (linux || darwin) && !slicelabels && !dedupelabels

package prompart

import (
	"bytes"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
)

func TestMappedLabelRowsReuseOwnedLabels(t *testing.T) {
	report, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: importFixture(t), Tenant: testTenant, Root: t.TempDir(), BatchSeries: 8,
		PartBytes: DefaultPartBytes, PrepareIndexImages: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	reader := openTestReader(t, report.Inventory, ReaderOptions{
		UseImportedIndexes: true, LabelResidentBytes: 4 << 20,
	})
	image := reader.blocks[0].parts[0].mapped
	if image == nil || image.rowLabels == nil {
		t.Fatal("expected a resident image with a decoded label cache")
	}

	builder := labels.NewScratchBuilder(8)
	want := image.materializeLabels(0, &builder)
	slot := &image.rowLabels[0]
	t.Run("concurrent consumers", func(t *testing.T) {
		for range 4 {
			t.Run("reader", func(t *testing.T) {
				t.Parallel()
				local := labels.NewScratchBuilder(8)
				for range 3 {
					if got := image.labelsAt(0, &local); !labels.Equal(got, want) {
						t.Errorf("decoded labels = %s, want %s", got, want)
					}
				}
			})
		}
	})
	entry := slot.labels.Load()
	if entry == nil || entry.row != 0 || !labels.Equal(entry.labels, want) {
		t.Fatal("repeated row was not retained")
	}
	cached := image.labelsAt(0, &builder)
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if image.rowLabels != nil {
		t.Fatal("close did not clear the label cache")
	}
	if !labels.Equal(cached, want) || !bytes.Equal(cached.Bytes(nil), want.Bytes(nil)) {
		t.Fatal("cached output did not survive close")
	}

	// Select uses the same materialization path as the decoded exact reader.
	req := prom.SelectRequest{Tenant: testTenant, Start: -10, End: 19, Matchers: []prom.Matcher{
		{Name: prom.NameLabel, Type: "!~", Value: "unsupported.+"},
		{Name: "optional", Type: "=", Value: ""},
	}}
	exact := openTestReader(t, report.Inventory, ReaderOptions{})
	mapped := openTestReader(t, report.Inventory, ReaderOptions{
		UseImportedIndexes: true, LabelResidentBytes: 4 << 20,
	})
	wantReply := selectImageResponse(t, exact, req)
	for range 3 {
		if got := selectImageResponse(t, mapped, req); !bytes.Equal(got, wantReply) {
			t.Fatal("mapped and decoded response bytes differ")
		}
	}

	for _, limits := range []prom.QueryLimits{
		{MaxFetchedSeries: 1, MaxFetchedChunks: 1, MaxSamples: 1},
		{MaxFetchedChunks: 1},
		{MaxSamples: 1},
	} {
		_, want := exact.SelectWithLimits(t.Context(), req, limits)
		_, got := mapped.SelectWithLimits(t.Context(), req, limits)
		if want == nil || got == nil || got.Error() != want.Error() {
			t.Fatalf("limits %+v: mapped error = %v, want %v", limits, got, want)
		}
	}
}

func TestMappedLabelRowBudget(t *testing.T) {
	const slotBytes = mappedLabelRowSlotBytes
	for _, test := range []struct {
		name        string
		rows        int
		slots       int
		budgetSlots int
	}{
		{name: "small part", rows: 7, slots: 7, budgetSlots: 7},
		{name: "wide part", rows: 1 << 20, slots: mappedLabelRowSlots, budgetSlots: mappedLabelRowSlots},
		{name: "shared budget", rows: 1 << 20, slots: smallMappedLabelRowSlots, budgetSlots: smallMappedLabelRowSlots},
		{name: "no headroom", rows: 1 << 20, budgetSlots: smallMappedLabelRowSlots - 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			residency := labelResidency{budget: int64(test.budgetSlots) * slotBytes}
			slots, charge := residency.reserveMappedLabelRows(test.rows)
			wantCharge := int64(test.slots) * slotBytes
			if slots != test.slots || charge != wantCharge || residency.used.Load() != wantCharge {
				t.Fatalf("reserved %d slots, charged %d, used %d; want %d slots and %d bytes",
					slots, charge, residency.used.Load(), test.slots, wantCharge)
			}
		})
	}
}
