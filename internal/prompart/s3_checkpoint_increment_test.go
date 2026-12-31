package prompart

import (
	"bytes"
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

func TestIntakeCheckpointIncrementCodec(t *testing.T) {
	var codec IntakeCheckpointCodec
	defer codec.Close()
	scope, epoch := v2part.Digest{1}, v2part.PartID{2}
	raw := bytes.Repeat([]byte("checkpoint changes"), 128)
	prior, _, err := codec.Encode(scope, epoch, 2, IntakeCheckpointIncrement{}, raw)
	if err != nil {
		t.Fatal(err)
	}
	anchor, body, err := codec.Encode(scope, epoch, 3, prior, raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(body) >= len(raw) {
		t.Fatal("increment was not compact")
	}
	gotPrior, gotRaw, err := codec.Decode(scope, anchor, body, 1<<20)
	if err != nil || gotPrior != prior || !bytes.Equal(gotRaw, raw) {
		t.Fatalf("increment round trip: predecessor %v, payload %d bytes, error %v", gotPrior, len(gotRaw), err)
	}

	for _, test := range []struct {
		name, want string
		change     func(*v2part.Digest, *IntakeCheckpointIncrement, []byte) []byte
	}{
		{"corrupt", "digest", func(_ *v2part.Digest, _ *IntakeCheckpointIncrement, b []byte) []byte {
			b[len(b)-1] ^= 1
			return b
		}},
		{"truncated", "decode", func(_ *v2part.Digest, a *IntakeCheckpointIncrement, b []byte) []byte {
			b = b[:len(b)-1]
			a.Digest = sha256.Sum256(b)
			return b
		}},
		{"foreign namespace", "scope", func(s *v2part.Digest, _ *IntakeCheckpointIncrement, b []byte) []byte {
			s[0]++
			return b
		}},
		{"foreign epoch", "epoch", func(_ *v2part.Digest, a *IntakeCheckpointIncrement, b []byte) []byte {
			a.Epoch[0]++
			return b
		}},
		{"reordered", "sequence", func(_ *v2part.Digest, a *IntakeCheckpointIncrement, b []byte) []byte {
			a.Through++
			return b
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			testScope, testAnchor := scope, anchor
			testBody := test.change(&testScope, &testAnchor, bytes.Clone(body))
			if _, _, err := codec.Decode(testScope, testAnchor, testBody, 1<<20); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("wanted %q error, got %v", test.want, err)
			}
		})
	}
}

func TestIntakeCheckpointOwnerFormats(t *testing.T) {
	lease := intakeCheckpointLease{
		binding: v2part.Digest{1},
		IntakeCheckpointFrontier: IntakeCheckpointFrontier{
			Owner: v2part.PartID{2}, Journal: ^uint64(0) - 1,
			Checkpoint: ^uint64(0) - 1, Digest: v2part.Digest{3},
		},
	}
	token := strings.Repeat("x", 26)
	rawV1 := string(lease.appendOwner([]byte(token)))
	got := intakeCheckpointLease{binding: lease.binding}
	if _, err := parseIntakeCheckpointOwner(rawV1, &got, false); err != nil || got.IntakeCheckpointFrontier != lease.IntakeCheckpointFrontier {
		t.Fatalf("new reader could not read V1: %v", err)
	}
	lease.Increment = IntakeCheckpointIncrement{Through: lease.Checkpoint - 1, Digest: v2part.Digest{4}, Epoch: v2part.PartID{5}}
	rawV2 := string(lease.appendOwner([]byte(token)))
	if len("released ")+len(rawV2) > 384 {
		t.Fatal("V2 format exceeds owner object read limit")
	}
	if _, err := parseIntakeCheckpointOwner(rawV2, &got, false); err != nil || got.IntakeCheckpointFrontier != lease.IntakeCheckpointFrontier {
		t.Fatalf("could not read V2 anchor with a later V1 link: %v", err)
	}
	got.binding[0]++
	if _, err := parseIntakeCheckpointOwner(rawV2, &got, false); err == nil {
		t.Fatal("accepted owner record scoped to a different checkpoint binding")
	}
}
