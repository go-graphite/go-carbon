package chunkstore

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
)

// Idle mutation-proof scopes expire after the default age of 72 hours.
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
	now = now.Add(72 * time.Hour)
	write(9920)
	if got := len(ttlHistory(t, s).Scopes); got != 1 {
		t.Fatalf("scopes at 72 hours = %d, want 1", got)
	}
	now = now.Add(time.Nanosecond)
	write(9930)
	assertNoProofHistory(t, s, "proof")
}

// Releasing the last 2 mutation-proof scopes in one batch leaves 0 history keys for the metric.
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

// Online orphan reclamation defaults to 32 MiB per second, at most 1 TiB or 8,589,934,592 IDs per tombstone, and a pause at 12 L0 sublevels.
func TestPerfOnlineReclaimDefaults(t *testing.T) {
	got, err := normalizeOnlineReclaim(OnlineReclaimOptions{})
	if err != nil || got.BytesPerSecond != 32<<20 || got.MaxBytes != 1<<40 || got.MaxIDs != 1<<33 || got.L0Threshold != 12 {
		t.Fatalf("orphan reclamation defaults = %+v, %v", got, err)
	}
}

// The transfer decoder accepts a 1 MiB wire name before applying the storage name limit.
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
