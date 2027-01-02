package chunkstore

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
)

// spec: By default, mutation-proof scopes survive a 24-hour interruption but are reclaimed on the next write after 72 hours idle.
func TestPerfMutationProofIdleTTL(t *testing.T) {
	now := time.Unix(10_000, 0)
	s, _ := openTestStore(t, "/store", Options{fs: vfs.NewMem(), Now: func() time.Time { return now }})
	defer closeTestStore(t, s)
	seedProof(t, s)
	windowProof(t, s)
	write := func(timestamp int64) {
		t.Helper()
		if err := s.UpdateManyForArchive(t.Context(), "proof", []Point{{Timestamp: timestamp, Value: 2}}, 12000); err != nil {
			t.Fatal(err)
		}
	}
	now = now.Add(24 * time.Hour)
	write(9920)
	if got := len(ttlHistory(t, s).Scopes); got != 1 {
		t.Fatalf("scopes after a 24-hour interruption = %d, want 1", got)
	}
	now = now.Add(48*time.Hour + time.Nanosecond)
	write(9930)
	assertNoProofHistory(t, s, "proof")
}

// spec: Releasing the last 2 mutation-proof scopes in one batch leaves 0 history keys for the metric.
func TestPerfMutationProofRelease(t *testing.T) {
	s := proofTestStore(t)
	defer closeTestStore(t, s)
	seedProof(t, s)
	windowProof(t, s)
	if _, _, err := s.MutationProof(t.Context(), "proof", 9950, 9970); err != nil {
		t.Fatal(err)
	}
	if got := len(ttlHistory(t, s).Scopes); got != 2 {
		t.Fatalf("fixture scopes = %d, want 2", got)
	}
	got := s.ReleaseMutationProofs(t.Context(), []ProofRelease{
		{Name: "proof", From: 9890, Until: 9910},
		{Name: "proof", From: 9950, Until: 9970},
	})
	if len(got) != 2 || got[0].Released != 1 || got[1].Released != 1 {
		t.Fatalf("batch release = %+v", got)
	}
	assertNoProofHistory(t, s, "proof")
}

// spec: Default online orphan reclamation limits estimated-byte pacing to 32 MiB/s and tombstones to 8,589,934,592 IDs and 1 TiB of estimated bytes (except one oversized ID), pausing by 12 L0 sublevels.
func TestPerfOnlineReclaimDefaults(t *testing.T) {
	got, err := normalizeOnlineReclaim(OnlineReclaimOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.BytesPerSecond == 0 || got.BytesPerSecond > 32<<20 || got.MaxBytes == 0 || got.MaxBytes > 1<<40 || got.MaxIDs == 0 || got.MaxIDs > 1<<33 || got.L0Threshold < 1 || got.L0Threshold > 12 {
		t.Fatalf("orphan reclamation exceeds foreground headroom envelope: %+v", got)
	}
}

// spec: The transfer decoder accepts a 1 MiB wire name before applying the storage name limit.
func TestPerfTransferWireNameLimit(t *testing.T) {
	for _, length := range []int{1 << 20, 1<<20 + 1} {
		name := strings.Repeat("x", length)
		var wire bytes.Buffer
		if err := WriteTransfer2(&wire, []TransferMetric{{Config: MetricConfig{Name: name}, Version: TransferVersion{Name: name}}}); err != nil {
			t.Fatal(err)
		}
		got, err := ReadTransfer(&wire, int64(wire.Len()))
		if length > 1<<20 {
			if !errors.Is(err, ErrTransferLimit) {
				t.Fatalf("over-limit wire name: %v", err)
			}
		} else if err != nil || len(got) != 1 || got[0].Config.Name != name || validateName(name) == nil {
			t.Fatalf("wire at limit did not decode independently of storage validation: %v", err)
		}
	}
}
