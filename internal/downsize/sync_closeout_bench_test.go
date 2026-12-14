package downsize

import (
	"context"
	"fmt"
	"testing"
	"time"
)

type closeoutBenchmarkStore struct {
	syncReadyBackend
	archives     []syncArchive
	unknownDonor bool
}

func (f closeoutBenchmarkStore) Info(_ context.Context, _ string, names []string) (map[string][]syncArchive, error) {
	out := make(map[string][]syncArchive, len(names))
	for _, name := range names {
		out[name] = f.archives
	}
	return out, nil
}

func (f closeoutBenchmarkStore) Proofs(ctx context.Context, store string, names []string) ([]string, error) {
	return f.WindowProofs(ctx, store, names, 0, 0)
}

func (f closeoutBenchmarkStore) WindowProofs(_ context.Context, store string, names []string, _, _ int64) ([]string, error) {
	if f.unknownDonor && store == syncD1 {
		return make([]string, len(names)), nil
	}
	return names, nil
}

func (f closeoutBenchmarkStore) Digest(_ context.Context, _ string, names []string, _, _ int64) (map[string][]syncDigest, error) {
	return closeoutBenchmarkDigests(names, syncDigest{Step: f.archives[0].Step, Count: 1, Hash: "1234"}), nil
}

func (f closeoutBenchmarkStore) SumDigest(_ context.Context, _ string, names []string, step, from, until int64) (map[string][]syncDigest, error) {
	return closeoutBenchmarkDigests(names, syncDigest{Step: step, From: from, Until: until, Count: 1, Hash: "1234"}), nil
}

func closeoutBenchmarkDigests(names []string, digest syncDigest) map[string][]syncDigest {
	out := make(map[string][]syncDigest, len(names))
	row := []syncDigest{digest}
	for _, name := range names {
		out[name] = row
	}
	return out
}

func BenchmarkFrozenDonorCloseoutRecheck64(b *testing.B) {
	benchmarkFrozenDonorCloseoutRecheck64(b, false)
}

func BenchmarkFrozenDonorCloseoutUnknownProofRecheck64(b *testing.B) {
	benchmarkFrozenDonorCloseoutRecheck64(b, true)
}

func benchmarkFrozenDonorCloseoutRecheck64(b *testing.B, unknownDonor bool) {
	b.Helper()
	const streams, batchSize = 64, 500
	o := syncOptions{
		to: syncT, from: []string{syncD1}, streams: streams, batch: batchSize, fullHistory: true, sampleEvery: 1, includeShort: true, settle: time.Minute,
		now:     func() time.Time { return time.Unix(syncTestNow, 0) },
		windows: syncRanges{{"cutover", syncTestNow - 86400, syncTestNow - 3600}},
	}
	var frontier syncFrontier
	frontier.scope.Now = syncTestNow
	fixture := closeoutBenchmarkStore{archives: []syncArchive{{60, 1440}, {600, 1008}, {3600, 8760}}, unknownDonor: unknownDonor}
	s := &syncer{o: o, b: fixture, frontier: &frontier}
	const count = 2 * streams * batchSize
	names := make([]string, count)
	for i := range names {
		names[i] = fmt.Sprintf("graphite.test.frozen_donor.metric.%06d.value", i)
	}
	donorTokens, _, err := s.windowProofsVersion(b.Context(), syncD1, names)
	if err != nil {
		b.Fatal(err)
	}
	deltas := make([]closeoutDelta, count)
	for i, name := range names {
		deltas[i] = closeoutDelta{closeoutName: closeoutName{name, int64(i)}, donor: closeoutDonorToken(donorTokens[i])}
	}
	b.ResetTimer()
	for range b.N {
		i := 0
		summary := closeoutRecheckSummary{maxMissing: 0}
		done, err := verifyCloseoutDeltas(b.Context(), o, fixture, frontier, count, 0, func() (closeoutDelta, bool, error) {
			if i == len(deltas) {
				return closeoutDelta{}, false, nil
			}
			delta := deltas[i]
			i++
			return delta, true, nil
		}, &summary, nil)
		if err != nil || done != count {
			b.Fatalf("checked %d of %d names: %v", done, count, err)
		}
		if unknownDonor && summary.unknownProof != count {
			b.Fatalf("checked %d of %d unknown-proof names", summary.unknownProof, count)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(b.N*count)/b.Elapsed().Seconds(), "names/s")
}
