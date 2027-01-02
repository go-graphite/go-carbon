package buckyd

import (
	"context"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/go-graphite/go-carbon/internal/chunkstore"
)

type perfDigestCodec struct {
	chunkstore.ContinuationCodec
	fetches, snapshots int
	from, until        int
}

func (codec *perfDigestCodec) Create(context.Context, chunkstore.ContinuationIO, chunkstore.Metadata, func() time.Time) error {
	return nil
}

func (codec *perfDigestCodec) Fetch(_ context.Context, _ chunkstore.ContinuationIO, metadata chunkstore.Metadata, from, until int, _ func() time.Time) (*chunkstore.Series, error) {
	codec.fetches++
	codec.from, codec.until = from, until
	return &chunkstore.Series{Metadata: metadata, FromTime: 9900, UntilTime: 9910, Step: 10, Values: []float64{2}}, nil
}

func (codec *perfDigestCodec) Snapshot(_ context.Context, _ chunkstore.ContinuationIO, metadata chunkstore.Metadata, _ func() time.Time) (chunkstore.Snapshot, error) {
	codec.snapshots++
	return chunkstore.Snapshot{Metadata: metadata}, nil
}

// spec: A transfer digest of a bounded window uses 1 range fetch and 0 full snapshot reads per metric.
func TestPerfTransferDigestWindow(t *testing.T) {
	codec := new(perfDigestCodec)
	service, store := newTestService(t, "/db", chunkstore.Options{ExactBlocks: true, Continuation: codec}.WithFS(vfs.NewMem()))
	const name = "digest.metric"
	_, err := store.Create(t.Context(), chunkstore.MetricConfig{
		Name: name, AggregationMethod: chunkstore.Average,
		Retentions: []chunkstore.Retention{{Step: 10, Count: 12}, {Step: 60, Count: 100}},
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.digest(t.Context(), DigestRequest{Names: []string{name}, From: 9900, Until: 9910})
	if err != nil || codec.fetches != 1 || codec.snapshots != 0 || codec.from != 9899 || codec.until != 9910 || len(result) != 1 || len(result[0].Archives) != 1 {
		t.Fatalf("digest %v, err=%v; %d fetches [%d,%d), %d snapshots", result, err, codec.fetches, codec.from, codec.until, codec.snapshots)
	}
}
