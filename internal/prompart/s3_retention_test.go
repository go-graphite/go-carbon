package prompart

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	"github.com/prometheus/client_golang/prometheus"
)

func TestS3RetentionLegacyFrontiers(t *testing.T) {
	f := IntakeCheckpointFrontier{
		Owner: v2part.PartID{1}, Journal: 20, Checkpoint: 16, Digest: v2part.Digest{1},
	}
	for _, incremental := range []bool{false, true} {
		if incremental {
			f.Increment = IntakeCheckpointIncrement{
				Through: 14, Digest: v2part.Digest{2}, Epoch: v2part.PartID{2},
			}
		}
		lease := &IntakeJournalLease{checkpoint: &intakeCheckpointLease{IntakeCheckpointFrontier: f}}
		plan, err := lease.PlanRetention()
		if err != nil || plan.Journal != 20 || plan.Checkpoint != 16 || plan.Base != 0 ||
			plan.Catalog != 0 || len(plan.Candidates) != 0 {
			t.Fatalf("incremental=%t, plan=%+v, err=%v", incremental, plan, err)
		}
	}
}

func TestS3RetentionPerKind(t *testing.T) {
	owner, other := v2part.PartID{1}, v2part.PartID{2}
	pin, pin2 := v2part.Digest{1}, v2part.Digest{2}
	publisher := &S3BlockPublisher{prefix: "blocks"}
	through, tail := publisher.sealKey(owner, 8), publisher.sealKey(owner, 9)
	journalBase := "prom-journal-v1/stream/"
	journal := func(first uint64) string { return fmt.Sprintf("%srequest-%020d", journalBase, first) }
	checkpoint := func(last uint64) string { return intakeCheckpointKey("links", owner, last, pin) }
	now := time.Unix(1_000_000, 0)
	proof := s3RetentionProof{
		owner: owner, journalBase: journalBase, checkpoint: "links", seals: "blocks",
		baseThrough: 10, catalogThrough: 8, serverTime: now, objectTimeout: 5 * time.Second,
		grace: 25 * time.Hour, held: make(map[string]struct{}),
	}
	eligibleAt := now.Add(-proof.grace)
	want := make(map[string]string)
	add := func(key string, release s3RetentionRelease, groupLast uint64, reason string) {
		t.Helper()
		proof.retired = append(proof.retired, s3RetentionObject{
			key: key, release: release, groupLast: groupLast, releasedAt: eligibleAt, bytes: 42,
		})
		if reason != "" {
			want[key] = reason
		}
	}
	add(journal(8), retentionRebased, 10, "journal group covered by full base")
	add(journal(10), retentionRebased, 11, "") // A group that crosses the floor.
	add(journal(13), retentionAttemptClosed, 13, "")
	add(journalBase+"owner", retentionRebased, 0, "")
	add(checkpoint(7), retentionRebased, 0, "checkpoint link cut by full base")
	add(intakeIncrementKey("links", owner, IntakeCheckpointIncrement{Through: 8, Digest: pin}), retentionRebased, 0,
		"checkpoint link cut by full base")
	add(checkpoint(10), retentionRebased, 0, "") // Compression dependency still pinned.
	proof.held[checkpoint(10)] = struct{}{}
	add(checkpoint(11), retentionRebased, 0, "")
	add(checkpoint(17), retentionAttemptClosed, 0, "checkpoint attempt fenced and closed")
	add(through, retentionReplaced, 0, "seal covered by full base and replacement catalog")
	add(tail, retentionReplaced, 0, "")
	add(publisher.sealKey(owner, 3), retentionExpired, 0, "seal covered by full base and catalog expiry")
	for _, kind := range []string{"manifest", "descriptor", "data", "index", "membership", "late"} {
		add(s3ObjectKey(through, kind, pin), retentionReplaced, 0, "seal covered by full base and replacement catalog")
		add(s3ObjectKey(tail, kind, pin), retentionReplaced, 0, "")
		pinned := s3ObjectKey(through, kind, pin2)
		add(pinned, retentionExpired, 0, "")
		proof.held[pinned] = struct{}{} // Static, draining or copy-pending closure.
	}
	add(s3ObjectKey(publisher.sealKey(owner, 15), "data", pin), retentionAttemptClosed, 0,
		"publication attempt fenced and closed")
	add(publisher.sealKey(owner, 15), retentionAttemptClosed, 0, "")
	add(s3ObjectKey(publisher.sealKey(other, 8), "manifest", pin), retentionReplaced, 0, "")
	add(s3ObjectKey(publisher.uploadKey("tenant", "01ARZ3NDEKTSV4RRFFQ69G5FAV"), "manifest", pin), retentionReplaced, 0, "")
	add(s3ObjectKey(through, "future", pin), retentionReplaced, 0, "")
	add(checkpoint(5), retentionRebased, 0, "")
	proof.retired[len(proof.retired)-1].releasedAt = eligibleAt.Add(time.Nanosecond)
	proof.retired = append(proof.retired, proof.retired[0]) // An object is counted once.
	f := IntakeCheckpointFrontier{Owner: owner, Journal: 20, Checkpoint: 16}
	plan, err := planS3Retention(f, &proof)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Base != 10 || plan.Catalog != 8 || plan.Journal != 20 || plan.Checkpoint != 16 {
		t.Fatalf("wrong frontiers: %+v", plan)
	}
	got := make(map[string]string)
	keys := make([]string, 0, len(plan.Candidates))
	for _, candidate := range plan.Candidates {
		got[candidate.Key] = candidate.Reason
		keys = append(keys, candidate.Key)
		if candidate.Bytes != 42 || candidate.Kind() == "" {
			t.Fatalf("invalid candidate: %+v", candidate)
		}
	}
	if !maps.Equal(got, want) || len(keys) != len(want) || !slices.IsSorted(keys) {
		t.Fatalf("candidate set: got %v, want %v", got, want)
	}
	testS3RetentionMetrics(t, plan)

	for _, change := range []func(*s3RetentionProof){
		func(p *s3RetentionProof) { p.owner = other },
		func(p *s3RetentionProof) { p.baseThrough = 17 },
		func(p *s3RetentionProof) { p.catalogThrough = 11 },
		func(p *s3RetentionProof) { p.held = nil },
		func(p *s3RetentionProof) { p.grace = 24 * time.Hour },
		func(p *s3RetentionProof) {
			conflict := p.retired[0]
			conflict.bytes++
			p.retired = append(p.retired, conflict)
		},
	} {
		broken := proof
		change(&broken)
		if refused, err := planS3Retention(f, &broken); err == nil || len(refused.Candidates) != 0 {
			t.Fatalf("unsafe proof emitted candidates: %+v, %v", refused, err)
		}
	}
}

func testS3RetentionMetrics(t *testing.T, plan S3RetentionPlan) {
	t.Helper()
	reg := prometheus.NewPedanticRegistry()
	metrics, err := prommetrics.NewOwner(reg)
	if err != nil {
		t.Fatal(err)
	}
	assertEmpty := func() {
		t.Helper()
		families, err := reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, family := range families {
			if strings.HasPrefix(family.GetName(), "prom_s3_retention_") {
				t.Fatal("retention metrics exported while disabled")
			}
		}
	}
	assertEmpty()
	if err := metrics.EnableRetention(reg); err != nil {
		t.Fatal(err)
	}
	plan.RecordMetrics(metrics.Retention)
	metrics.Retention.ObserveScan(time.Now(), nil)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]float64)
	for _, family := range families {
		for _, metric := range family.Metric {
			if strings.HasPrefix(family.GetName(), "prom_s3_retention_") && len(metric.Label) == 1 {
				got[family.GetName()+"/"+metric.Label[0].GetValue()] = metric.GetGauge().GetValue()
			}
		}
	}
	for label, value := range map[string]float64{
		"prom_s3_retention_frontier/journal": 20, "prom_s3_retention_frontier/checkpoint": 16,
		"prom_s3_retention_frontier/base": 10, "prom_s3_retention_frontier/catalog": 8,
		"prom_s3_retention_candidate_objects/checkpoint": 3, "prom_s3_retention_candidate_bytes/data": 84,
		"prom_s3_retention_candidate_objects/owner": 0, "prom_s3_retention_candidate_objects/import": 0,
		"prom_s3_retention_candidate_objects/membership": 1, "prom_s3_retention_candidate_objects/late": 1,
		"prom_s3_retention_scan_duration_seconds/success": 0,
	} {
		if n, ok := got[label]; !ok || n != value {
			t.Errorf("%s = %g (%t), want %g", label, n, ok, value)
		}
	}
	metrics.Unregister(reg)
	assertEmpty()
}
