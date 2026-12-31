package v2placement

import "fmt"

// Position is a component of a durable owner/journal frontier, not a timestamp.
type Position struct {
	Owner  string `json:"owner"`
	Cursor uint64 `json:"cursor"`
}
type Frontier []Position

func (f Frontier) Validate() error {
	_, err := f.cursors()
	return err
}

func (f Frontier) cursors() (map[string]uint64, error) {
	if len(f) == 0 {
		return nil, fmt.Errorf("empty frontier")
	}
	cursors := make(map[string]uint64, len(f))
	for _, p := range f {
		if _, seen := cursors[p.Owner]; p.Owner == "" || seen {
			return nil, fmt.Errorf("invalid frontier")
		}
		cursors[p.Owner] = p.Cursor
	}
	return cursors, nil
}

func (f Frontier) Covers(other Frontier) bool {
	cursors, err := f.cursors()
	if err != nil || other.Validate() != nil {
		return false
	}
	for _, p := range other {
		if cursor, found := cursors[p.Owner]; !found || cursor < p.Cursor {
			return false
		}
	}
	return true
}

type Roots struct {
	Parts      string `json:"parts"`
	Catalog    string `json:"catalog"`
	Policy     string `json:"policy"`
	Tombstones string `json:"tombstones"`
}

func (r Roots) Validate() error {
	for _, v := range []string{r.Parts, r.Catalog, r.Policy, r.Tombstones} {
		if !validDigest(v) {
			return fmt.Errorf("invalid coverage root")
		}
	}
	return nil
}

type EndMarker struct {
	Lane    Lane   `json:"lane"`
	Final   uint64 `json:"final"`
	Durable uint64 `json:"durable"`
}

// Fence is evidence emitted only after intake closes and every registered lane
// has drained into durable core commits. Digests identify evidence, not signatures;
// transport authentication and durable-core attestation remain caller obligations.
type Fence struct {
	Group     string      `json:"group"`
	Replica   string      `json:"replica"`
	Store     string      `json:"store"`
	Epoch     uint64      `json:"epoch"`
	MapDigest string      `json:"map_digest"`
	Operation string      `json:"operation"`
	WriterSet string      `json:"writer_set"`
	Ends      []EndMarker `json:"ends"`
	Frontier  Frontier    `json:"frontier"`
	Roots     Roots       `json:"roots"`
}

func (f Fence) Digest() string { return digest(f) }
func (f Fence) Validate(d Document) error {
	r, err := d.Lookup(f.Group, f.Replica)
	if err != nil {
		return err
	}
	return f.validate(r, d.Digest())
}

func (f Fence) validate(r Replica, mapDigest string) error {
	if f.Epoch != r.Epoch || f.MapDigest != mapDigest {
		return fmt.Errorf("fence: %w", ErrStaleEpoch)
	}
	if f.Store != r.Writer || f.Operation == "" || f.WriterSet != digest(r.Producers) || len(f.Ends) != len(r.Producers) {
		return fmt.Errorf("fence identity mismatch")
	}
	remaining := make(map[Lane]struct{}, len(r.Producers))
	for _, l := range r.Producers {
		remaining[l] = struct{}{}
	}
	for _, m := range f.Ends {
		if _, found := remaining[m.Lane]; !found || m.Final != m.Durable {
			return fmt.Errorf("missing or undrained producer lane")
		}
		delete(remaining, m.Lane)
	}
	if err := f.Frontier.Validate(); err != nil {
		return err
	}
	return f.Roots.Validate()
}

// Coverage binds the target's installed generation to all historical source
// roots and the exact old fence. Hashes are per manifest/part, never per name.
type Coverage struct {
	Group       string        `json:"group"`
	Replica     string        `json:"replica"`
	Store       string        `json:"store"`
	Epoch       uint64        `json:"epoch"`
	MapDigest   string        `json:"map_digest"`
	Operation   string        `json:"operation"`
	FenceDigest string        `json:"fence_digest"`
	Frontier    Frontier      `json:"frontier"`
	Roots       Roots         `json:"roots"`
	Required    []Requirement `json:"required"`
}

func (c Coverage) Digest() string { return digest(c) }

type Activation struct {
	Fence    Fence    `json:"fence"`
	Coverage Coverage `json:"coverage"`
}

func (a Activation) validate(before, after Replica, oldDigest, nextDigest, operation string) error {
	f, c := a.Fence, a.Coverage
	if err := f.validate(before, oldDigest); err != nil {
		return err
	}
	if c.Epoch != after.Epoch || c.MapDigest != nextDigest {
		return fmt.Errorf("coverage: %w", ErrStaleEpoch)
	}
	if before.Epoch == ^uint64(0) || after.Epoch != before.Epoch+1 ||
		f.Operation != operation || c.Operation != operation || c.Group != f.Group ||
		c.Replica != f.Replica || c.Store != after.Writer || c.FenceDigest != f.Digest() {
		return fmt.Errorf("activation identity mismatch")
	}
	if !c.Frontier.Covers(f.Frontier) {
		return fmt.Errorf("target frontier has gaps")
	}
	if err := c.Roots.Validate(); err != nil {
		return err
	}
	seen := map[Requirement]bool{}
	for _, q := range c.Required {
		if seen[q] {
			return fmt.Errorf("duplicate target coverage")
		}
		seen[q] = true
	}
	if len(seen) != len(after.Required) {
		return fmt.Errorf("historical coverage differs")
	}
	for _, q := range after.Required {
		if !seen[q] {
			return fmt.Errorf("missing historical coverage")
		}
	}
	return nil
}
func (d Document) ValidateTransition(next Document, receipts []Activation) error {
	after := next.replicaIndex()
	if err := d.validateSuccessor(next, after); err != nil {
		return err
	}
	byScope := make(map[replicaKey]Activation, len(receipts))
	for _, a := range receipts {
		key := replicaKey{a.Fence.Group, a.Fence.Replica}
		if _, exists := byScope[key]; exists {
			return fmt.Errorf("duplicate activation for %s/%s", key.group, key.replica)
		}
		byScope[key] = a
	}
	oldDigest, nextDigest := d.Digest(), next.Digest()
	for _, g := range d.Groups {
		group := g.Selector.GroupID()
		for _, r := range g.Replicas {
			key := replicaKey{group, r.ID}
			n := after[key]
			if n.Epoch == r.Epoch {
				continue
			}
			a, present := byScope[key]
			if !present {
				return fmt.Errorf("epoch activation for %s/%s requires fence and coverage", group, r.ID)
			}
			if err := a.validate(r, n, oldDigest, nextDigest, next.Operation); err != nil {
				return fmt.Errorf("activation %s/%s: %w", group, r.ID, err)
			}
			delete(byScope, key)
		}
	}
	if len(byScope) != 0 {
		return fmt.Errorf("%d unrelated activation receipt(s)", len(byScope))
	}
	return nil
}
