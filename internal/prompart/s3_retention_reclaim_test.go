package prompart

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

func TestIntakeReclaimStockReservesUnknownPUT(t *testing.T) {
	r := &IntakeReclaimer{scope: s3RetentionScope{journal: "prom-journal-v1/stream/"}, stock: intakeStock{
		budget: IntakeStockBudget{Bytes: 5000, Keys: 6, PublicationBytes: 1000, PublicationKeys: 2,
			ReclamationBytes: 2000, ReclamationKeys: 2},
		keys: make(map[string]uint64),
	}}
	key1 := r.scope.journal + "request-00000000000000000001"
	if err := r.ReserveJournalGroup(1, 2000); err != nil {
		t.Fatal(err)
	}
	if err := r.stock.commitJournal(key1, 1300); err != nil {
		t.Fatal(err)
	}
	r.ReleaseUnusedJournalCredit() // The attempted PUT may have persisted.
	if err := r.ReserveJournalGroup(2, 701); !errors.Is(err, ErrIntakeStockCredit) {
		t.Fatalf("ambiguous frame's byte charge was released: %v", err)
	}
	if err := r.stock.commitJournal(key1, 1300); err != nil {
		t.Fatalf("same-key retry spent credit again: %v", err)
	}
	if err := r.ReserveJournalGroup(2, 700); err != nil {
		t.Fatal(err)
	}
	if err := r.ReserveJournalGroup(3, 1); !errors.Is(err, ErrIntakeJournalConflict) {
		t.Fatalf("two journal groups reserved simultaneously: %v", err)
	}
	r.ReleaseUnusedJournalCredit() // Zero-sample or rejected group never attempted a PUT.
	if r.stock.bytes != 1300 || len(r.stock.keys) != 1 {
		t.Fatalf("wrong retained charge: %d bytes, %v", r.stock.bytes, r.stock.keys)
	}
	if err := r.stock.reserve("staged-seal", 100, stockPublication); err != nil {
		t.Fatal(err)
	}
	if err := r.reservePlan("durable-plan", 500, stockReclamation); err != nil {
		t.Fatal(err)
	}
	if err := r.ReserveJournalGroup(2, 1); !errors.Is(err, ErrIntakeStockCredit) {
		t.Fatalf("staging and plan objects did not count against the owner total: %v", err)
	}
	r.stock.release(key1) // The sweeper has verified physical deletion.
	r.stock.release("durable-plan")
	r.stock.release("durable-plan/cursor")
	r.stock.release("durable-plan/mark")
	if err := r.ReserveJournalGroup(2, 1900); err != nil {
		t.Fatalf("verified deletion did not return credit: %v", err)
	}
}

func TestIntakeReclaimPlanScopeAndGroupBounds(t *testing.T) {
	owner, link := v2part.PartID{1}, v2part.Digest{2}
	r := IntakeReclaimer{owner: owner, binding: v2part.Digest{3}, checkpoint: "checkpoint"}
	r.scope = newS3RetentionScope(&s3RetentionProof{owner: owner, checkpoint: r.checkpoint,
		journalBase: "prom-journal-v1/stream/", seals: "blocks"})
	old := IntakeCheckpointBase{Through: 2, Link: v2part.Digest{4}, Digest: v2part.Digest{5}}
	next := IntakeCheckpointBase{Through: 5, Link: link, Digest: v2part.Digest{6}}
	plan := intakeDeletePlan{
		Version: 1, Owner: owner, Epoch: v2part.PartID{7}, Scope: r.binding,
		Before: IntakeCheckpointFrontier{Owner: owner, Journal: 6, Checkpoint: 5, Base: old, Digest: link},
		After:  next, Seal: v2part.Digest{8}, Roots: v2part.Digest{9}, OwnerRecord: v2part.Digest{10},
		Observed: time.Unix(100, 0), Grace: intakeRetentionMinimumGrace + time.Second,
	}
	base := intakeBaseKey(r.checkpoint, owner, old)
	group := intakeDeleteKey{Key: r.scope.journal + "request-00000000000000000003", ETag: "\"etag\"", Bytes: 19, First: 3, Last: 5}
	for _, tc := range []struct {
		name string
		key  intakeDeleteKey
		want bool
	}{
		{"closed group at F", group, true},
		{"group crossing F", intakeDeleteKey{Key: group.Key, ETag: group.ETag, Bytes: 19, First: 3, Last: 6}, false},
		{"journal after F", intakeDeleteKey{Key: r.scope.journal + "request-00000000000000000006", ETag: group.ETag, Bytes: 19, First: 6, Last: 6}, false},
		{"obsolete base manifest", intakeDeleteKey{Key: base, ETag: group.ETag, Bytes: 87}, true},
		{"obsolete base shard", intakeDeleteKey{Key: intakeBaseShardKey(base, 1, link), ETag: group.ETag, Bytes: 19}, true},
		{"current base shard", intakeDeleteKey{Key: intakeBaseShardKey(intakeBaseKey(r.checkpoint, owner, next), 1, link), ETag: group.ETag, Bytes: 19}, false},
		{"legacy link", intakeDeleteKey{Key: intakeCheckpointKey(r.checkpoint, owner, 5, link), ETag: group.ETag, Bytes: 19}, true},
		{"incremental link", intakeDeleteKey{Key: intakeIncrementKey(r.checkpoint, owner, IntakeCheckpointIncrement{Through: 4, Digest: link}), ETag: group.ETag, Bytes: 19}, true},
		{"other owner link", intakeDeleteKey{Key: intakeCheckpointKey(r.checkpoint, v2part.PartID{10}, 5, link), ETag: group.ETag, Bytes: 19}, false},
		{"owner record", intakeDeleteKey{Key: r.scope.journal + "owner", ETag: group.ETag, Bytes: 19}, false},
		{"seal slot", intakeDeleteKey{Key: r.scope.seals + "00000000000000000001", ETag: group.ETag, Bytes: 19}, false},
		{"seal payload", intakeDeleteKey{Key: s3ObjectKey(r.scope.seals+"00000000000000000001", "data", link), ETag: group.ETag, Bytes: 19}, false},
		{"wrong shard shape", intakeDeleteKey{Key: base + "/00000002-" + strings.Repeat("x", 64), ETag: group.ETag, Bytes: 19}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan.Keys = []intakeDeleteKey{tc.key}
			if got := r.validPlan(plan); got != tc.want {
				t.Fatalf("validPlan(%q) = %t, want %t", tc.key.Key, got, tc.want)
			}
		})
	}
}
