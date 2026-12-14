package v2placement

import (
	"fmt"
	"reflect"
)

// AuthorizeRetirement checks the donor side of a verified adoption. The
// caller must hold the destination publication stable and verify the source
// inventory before authorizing a detach or an unlink.
func AuthorizeRetirement(before, verified, current Document, receipts []Activation, source, copyDigest string) error {
	if source == "" || !validDigest(copyDigest) || len(receipts) == 0 {
		return fmt.Errorf("retirement requires a source and verified coverage")
	}
	if current.Digest() != verified.Digest() {
		return fmt.Errorf("retirement placement changed: %w", ErrStaleEpoch)
	}
	if err := before.ValidateTransition(verified, receipts); err != nil {
		return err
	}
	replicas := current.replicaIndex()
	moved := make(map[string]bool, len(receipts))
	for _, receipt := range receipts {
		f, c := receipt.Fence, receipt.Coverage
		r := replicas[replicaKey{f.Group, f.Replica}]
		if f.Store != source || c.Store == source || r.Writer != c.Store ||
			r.Epoch != c.Epoch || f.Roots.Parts != copyDigest || c.Roots.Parts != copyDigest {
			return fmt.Errorf("retirement requires this donor's fence and adopted successor for %s/%s", f.Group, f.Replica)
		}
		moved[f.Group] = true
	}
	for scope, r := range replicas {
		if moved[scope.group] && r.Writer == source {
			return fmt.Errorf("donor still owns writes for %s/%s", scope.group, scope.replica)
		}
	}
	return nil
}

// ValidateRetirementRollback requires a forward, fenced handback of exactly
// the adopted scopes. Reinstalling the predecessor would reuse an old epoch.
func ValidateRetirementRollback(current, next Document, adopted, handback []Activation, source, copyDigest string) error {
	if err := current.ValidateTransition(next, handback); err != nil {
		return err
	}
	restoring := make(map[replicaKey]Activation, len(adopted))
	for _, a := range adopted {
		restoring[replicaKey{a.Fence.Group, a.Fence.Replica}] = a
	}
	if len(restoring) != len(handback) {
		return fmt.Errorf("handback must cover exactly the retired replicas")
	}
	for _, a := range handback {
		key := replicaKey{a.Fence.Group, a.Fence.Replica}
		old, found := restoring[key]
		if !found || a.Fence.Store != old.Coverage.Store || a.Coverage.Store != source ||
			a.Fence.Epoch != old.Coverage.Epoch || a.Coverage.Roots.Parts != copyDigest {
			return fmt.Errorf("invalid retirement handback for %s/%s", key.group, key.replica)
		}
		// This rollback only reattaches the original bytes. Any advancement
		// must be copied back and adopted through an ordinary relocation.
		if a.Fence.Roots != old.Coverage.Roots || a.Coverage.Roots != old.Fence.Roots ||
			!equalFrontier(a.Fence.Frontier, old.Coverage.Frontier) ||
			!equalFrontier(a.Coverage.Frontier, old.Fence.Frontier) {
			return fmt.Errorf("retirement handback has different durable coverage for %s/%s", key.group, key.replica)
		}
	}
	for key, replica := range current.replicaIndex() {
		if _, ok := restoring[key]; !ok {
			after, err := next.Lookup(key.group, key.replica)
			if err != nil || !reflect.DeepEqual(replica, after) {
				return fmt.Errorf("handback changes an unrelated replica %s/%s", key.group, key.replica)
			}
		}
	}
	return nil
}

func equalFrontier(a, b Frontier) bool {
	return a.Covers(b) && b.Covers(a)
}
