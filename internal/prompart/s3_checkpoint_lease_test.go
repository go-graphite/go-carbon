package prompart

import (
	"errors"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

func TestIntakeCheckpointExpiredWriter(t *testing.T) {
	// No client is installed: an expired writer must fail before touching S3.
	lease := &IntakeJournalLease{
		journal:    &IntakeJournal{timeout: time.Second},
		start:      time.Now().Add(-intakeLeaseSafe),
		checkpoint: &intakeCheckpointLease{},
	}
	if _, err := lease.CommitCheckpointGroup(t.Context(), "request-1", 1, 1, []byte("frame")); !errors.Is(err, ErrIntakeFenced) {
		t.Fatalf("group commit with expired proof: %v", err)
	}
	if err := lease.RecoverJournalFrontier(t.Context(), 1); !errors.Is(err, ErrIntakeFenced) {
		t.Fatalf("recovery with expired proof: %v", err)
	}
	if err := lease.CommitCheckpoint(t.Context(), 1, 1, v2part.Digest{}, v2part.Digest{1}, IntakeCheckpointIncrement{}); err == nil {
		t.Fatal("checkpoint advanced beyond the journal")
	}
	if _, _, err := lease.SealCommitContext(t.Context()); !errors.Is(err, ErrIntakeFenced) {
		t.Fatalf("seal publish with expired proof: %v", err)
	}
	if frontier := lease.CheckpointFrontier(); frontier.Journal != 0 || frontier.Checkpoint != 0 {
		t.Fatalf("expired writer advanced frontier: %+v", frontier)
	}
}
