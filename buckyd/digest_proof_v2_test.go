package buckyd

import (
	"context"
	"testing"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
)

func TestDigestWindowMutationProof(t *testing.T) {
	s, db := testService(t)
	ctx := context.Background()
	c := chunkstore.MetricConfig{Name: "bounded.proof", Retentions: []chunkstore.Retention{{Step: 10, Count: 1200}}, AggregationMethod: chunkstore.Average}
	if _, e := db.Create(ctx, c); e != nil {
		t.Fatal(e)
	}
	get := func(from, until int64) DigestResult {
		t.Helper()
		r := DigestRequest{Names: []string{c.Name}, Mode: "proof-v2", From: from, Until: until}
		if e := r.validate(); e != nil {
			t.Fatal(e)
		}
		out, e := s.digest(ctx, r)
		if e != nil {
			t.Fatal(e)
		}
		if out[0].Mode != "proof-v2" || len(out[0].Proof) != 64 || out[0].Reason == "" {
			t.Fatalf("invalid proof: %+v", out)
		}
		return out[0]
	}
	before := get(9890, 9910)
	if e := db.UpdateMany(ctx, c.Name, []chunkstore.Point{{Timestamp: 9920, Value: 2}}); e != nil {
		t.Fatal(e)
	}
	if get(9890, 9910).Proof != before.Proof {
		t.Fatal("outside-window update invalidated proof")
	}
	if e := db.UpdateMany(ctx, c.Name, []chunkstore.Point{{Timestamp: 9900, Value: 1}}); e != nil {
		t.Fatal(e)
	}
	if get(9890, 9910).Proof == before.Proof {
		t.Fatal("in-window update reused proof")
	}
	if get(9890, 9910).Proof == get(9880, 9910).Proof {
		t.Fatal("window bounds missing from proof")
	}
}
func TestDigestProofV2RequiresExplicitBounds(t *testing.T) {
	for _, r := range []DigestRequest{{Names: []string{"m"}, Mode: "proof-v2"}, {Names: []string{"m"}, Mode: "proof-v2", From: 2, Until: 1}} {
		if r.validate() == nil {
			t.Fatal("invalid bounds accepted")
		}
	}
}

// proof-v3 keeps its token when a write after Until rolls into a coarse slot
// that spans Until; proof-v2 for the same window moves. Bounds stay explicit.
func TestDigestContainedMutationProof(t *testing.T) {
	s, db := testService(t)
	ctx := context.Background()
	c := chunkstore.MetricConfig{Name: "contained.proof", Retentions: []chunkstore.Retention{{Step: 10, Count: 1200}, {Step: 1000, Count: 100}}, AggregationMethod: chunkstore.Average}
	if _, e := db.Create(ctx, c); e != nil {
		t.Fatal(e)
	}
	if e := db.UpdateMany(ctx, c.Name, []chunkstore.Point{{Timestamp: 9800, Value: 1}}); e != nil {
		t.Fatal(e)
	}
	get := func(mode string) string {
		t.Helper()
		r := DigestRequest{Names: []string{c.Name}, Mode: mode, From: 1, Until: 9905}
		if e := r.validate(); e != nil {
			t.Fatal(e)
		}
		out, e := s.digest(ctx, r)
		if e != nil {
			t.Fatal(e)
		}
		if out[0].Mode != mode || len(out[0].Proof) != 64 || !out[0].Found {
			t.Fatalf("invalid proof: %+v", out)
		}
		return out[0].Proof
	}
	v3, v2 := get("proof-v3"), get("proof-v2")
	if v3 == v2 {
		t.Fatal("proof-v3 token equals proof-v2 token")
	}
	if e := db.UpdateMany(ctx, c.Name, []chunkstore.Point{{Timestamp: 9950, Value: 5}}); e != nil {
		t.Fatal(e)
	}
	if get("proof-v3") != v3 {
		t.Fatal("write after Until moved proof-v3")
	}
	if get("proof-v2") == v2 {
		t.Fatal("spanning rollup kept proof-v2")
	}
	if (DigestRequest{Names: []string{"m"}, Mode: "proof-v3"}).validate() == nil {
		t.Fatal("proof-v3 without bounds accepted")
	}
}
