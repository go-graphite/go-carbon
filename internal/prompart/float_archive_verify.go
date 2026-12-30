package prompart

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/prometheus/prometheus/model/labels"
)

// Local-only provenance. The published query manifest uses the existing
// archive inventory format.
type verifiedFloatArchive struct {
	Version  uint8
	SealEnds []uint64
}

func (v verifiedFloatArchive) valid(first, last uint64) bool {
	if v.Version != 1 || first == 0 || len(v.SealEnds) < 2 || v.SealEnds[len(v.SealEnds)-1] != last {
		return false
	}
	previous := first - 1
	for _, end := range v.SealEnds {
		if end <= previous {
			return false
		}
		previous = end
	}
	return true
}

// VerifiedFloatArchiveInputs returns the explicit archive start and the
// seal boundaries authenticated by the committed local manifest.
func VerifiedFloatArchiveInputs(dir string, owner v2part.PartID, last uint64) (uint64, []uint64, error) {
	m, err := localFloatGenerationManifest(dir, owner, last, floatArchiveStream)
	if err != nil {
		return 0, nil, err
	}
	first := m.Source.MinOrder
	if m.VerifiedArchive == nil {
		return 0, nil, fmt.Errorf("Prometheus archive [%d,%d] requires a verified backfill", first, last)
	}
	return first, m.VerifiedArchive.SealEnds, nil
}

type archiveRowVerification struct {
	index   bytes.Reader
	reader  sourceChunkReader
	run     sourceRun
	samples sampleDecoder
}

func (v *archiveRowVerification) check(ctx context.Context, b *partBuilder, key labels.Labels, src sourceRun, want []sample) error {
	v.index.Reset(b.row)
	gotKey, err := readSourceRowKey(&v.index)
	if err != nil || !labels.Equal(gotKey, key) {
		return errors.Join(errors.New("archive readback labels differ from merge"), err)
	}
	offset := b.desc.DataRawBytes
	index, err := readRunIndex(&v.index, &offset, offset+uint64(len(b.dataRow)))
	if err != nil || v.index.Len() != 0 || index.Bytes != uint64(len(b.dataRow)) ||
		index.MinMS != want[0].Timestamp || index.MaxMS != want[len(want)-1].Timestamp {
		return errors.Join(errors.New("archive readback index differs from merge"), err)
	}
	if err := v.reader.readRunPlan(b.dataRow, &b.desc, &v.run, true, nil); err != nil {
		return err
	}
	if !equalSourceRun(src, v.run) {
		return errors.New("archive readback chunk boundaries or bytes differ from merge")
	}
	got, err := v.samples.decode(ctx, v.run)
	if err != nil {
		return err
	}
	if len(got) != len(want) {
		return errors.New("archive readback sample count differs from merge")
	}
	for i, point := range got {
		expected := want[i]
		if point.Timestamp != expected.Timestamp || point.StartTimestamp != expected.StartTimestamp || !equalSampleValue(point, expected) {
			return fmt.Errorf("archive readback sample differs from merge at %d", expected.Timestamp)
		}
	}
	return nil
}
