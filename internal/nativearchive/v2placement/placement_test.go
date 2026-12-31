package v2placement

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
)

func TestGoldenRoutingAndMap(t *testing.T) {
	raw, err := os.ReadFile("testdata/routing-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var data struct {
		Routing Routing `json:"routing"`
		Vectors []struct {
			Name   string   `json:"name"`
			Group  string   `json:"group"`
			VShard uint32   `json:"vshard"`
			Cell   []uint32 `json:"cell"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		t.Fatal(err)
	}
	for _, v := range data.Vectors {
		s, shard, err := data.Routing.Select(v.Name)
		if err != nil || shard != v.VShard || s.GroupID() != v.Group || !slices.Equal(s.Cell, v.Cell) {
			t.Fatalf("%q = %+v, shard %d, err %v", v.Name, s, shard, err)
		}
	}
	raw, err = os.ReadFile("testdata/map-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	doc, err := Decode(bytes.NewReader(raw))
	const want = "943319b0cc9be1b2061acf9db29fa03bbbe56d24e51112207b06e723d4988354"
	if err != nil || doc.Digest() != want {
		t.Fatalf("v1 digest = %s, err = %v", doc.Digest(), err)
	}
}

func exampleSpec() BootstrapSpec {
	lanes := []Lane{{Producer: "relay-b", Stream: "west"}, {Producer: "relay-a", Stream: "east"}}
	return BootstrapSpec{
		Domain: "example", Operation: "bootstrap", Span: 1024,
		Namespaces: []Namespace{{ID: "private", Prefix: "tenant-a/internal/"}, {ID: "default"}, {ID: "tenant-a", Prefix: "tenant-a/"}},
		Replicas:   []ReplicaSpec{{ID: "east", Slots: []string{"a", "hole"}, Producers: slices.Clone(lanes)}, {ID: "west", Slots: []string{"b", "b", "a"}, Producers: lanes}},
		Stores: []Store{
			{ID: "b", Write: "b:2003", Read: "b:8080", Copy: "b:8081"},
			{ID: "hole", Blackhole: true},
			{ID: "a", Write: "a:2003", Read: "a:8080", Copy: "a:8081"},
		},
	}
}

func testDerive(t *testing.T, data BootstrapSpec) Document {
	t.Helper()
	doc, err := Derive(bytes.NewReader(marshal(t, data)))
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

func marshal(t *testing.T, data any) []byte {
	t.Helper()
	b, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestDeriveCanonicalAndPreserveSlots(t *testing.T) {
	spec := exampleSpec()
	doc := testDerive(t, spec)
	slices.Reverse(spec.Namespaces)
	slices.Reverse(spec.Replicas)
	slices.Reverse(spec.Stores)
	for _, r := range spec.Replicas {
		slices.Reverse(r.Producers)
	}
	again := testDerive(t, spec)
	if !bytes.Equal(marshal(t, doc), marshal(t, again)) {
		t.Fatal("reordering unordered inputs changed map bytes")
	}
	checks := map[string]string{"metric": "default", "tenant-ab/metric": "default", "tenant-a/metric": "tenant-a", "tenant-a/internal/metric": "private"}
	for _, replica := range spec.Replicas {
		resolver, err := NewResolver(doc, replica.ID)
		if err != nil {
			t.Fatal(err)
		}
		for name, namespace := range checks {
			t.Run(replica.ID+"/"+name, func(t *testing.T) {
				t.Parallel()
				s, err := resolver.Select(name)
				slot, slotErr := LegacySlot(name, uint32(len(replica.Slots)))
				if err != nil || slotErr != nil || s.Namespace != namespace || s.Replica.Writer != replica.Slots[slot] || s.Replica.Epoch != 1 {
					t.Fatalf("%q = %+v, slot %d, errors %v %v", name, s, slot, err, slotErr)
				}
				if s.Replica.Writer == "hole" && (len(s.Replica.Read) != 0 || len(s.Replica.CopySources) != 0 || len(s.Replica.Producers) != 0) {
					t.Fatalf("blackhole has authorities: %+v", s)
				}
			})
		}
	}
	if len(doc.Groups) != 48 {
		t.Fatalf("groups = %d, want all 48 feasible cells and ranges", len(doc.Groups))
	}
}

func TestRejectAmbiguousMap(t *testing.T) {
	for _, input := range []string{
		`{"schema":1,"schema":1}`, `{"schema":1,"Schema":1}`, `{"unknown":0}`, `{} {}`, "\xff",
	} {
		if _, err := Decode(strings.NewReader(input)); err == nil {
			t.Errorf("accepted corrupt/ambiguous map %q", input)
		}
	}
	raw := marshal(t, testDerive(t, exampleSpec()))
	valid := bytes.Replace(raw, []byte(`"example"`), []byte(`"\ud83d\udc27\\ud800"`), 1)
	if d, err := Decode(bytes.NewReader(valid)); err != nil || d.Domain != `🐧\ud800` {
		t.Fatalf("valid surrogate pair and literal backslash: got %q, err=%v", d.Domain, err)
	}
	for _, invalid := range []string{`"\udc00"`, `"\ud800"`, `"\ud800\ud800"`} {
		broken := bytes.Replace(raw, []byte(`"example"`), []byte(invalid), 1)
		if _, err := Decode(bytes.NewReader(broken)); err == nil || !strings.Contains(err.Error(), "unpaired UTF-16") {
			t.Errorf("unpaired surrogate %s: got %v", invalid, err)
		}
	}
}

func authorityFixture(t *testing.T) (authorityFile, Selection) {
	t.Helper()
	old := testDerive(t, exampleSpec())
	next, err := Decode(bytes.NewReader(marshal(t, old)))
	if err != nil {
		t.Fatal(err)
	}
	const selected = "tenant-a/metric"
	selectedOld, err := old.Select(selected, "west")
	if err != nil {
		t.Fatal(err)
	}
	before := selectedOld.Replica
	next.Revision, next.Predecessor, next.Operation = 2, old.Digest(), "move-1"
	root := strings.Repeat("a", 64)
	req := Requirement{Source: before.Writer, Root: root}
	for i := range next.Groups {
		g := &next.Groups[i]
		if g.Selector.GroupID() != selectedOld.Group {
			continue
		}
		for j := range g.Replicas {
			replica := &g.Replicas[j]
			if replica.ID == before.ID {
				target := "a"
				if before.Writer == target {
					target = "b"
				}
				replica.Writer, replica.Epoch = target, replica.Epoch+1
				replica.Read = append(replica.Read, target)
				replica.CopySources = append(replica.CopySources, target)
				replica.Required = []Requirement{req}
			}
		}
	}
	sel, err := next.Select(selected, "west")
	if err != nil {
		t.Fatal(err)
	}
	fence := Fence{
		Group: sel.Group, Replica: before.ID, Store: before.Writer, Epoch: before.Epoch,
		MapDigest: old.Digest(), Operation: next.Operation, WriterSet: digest(before.Producers),
		Frontier: Frontier{{Owner: "owner", Cursor: 4}}, Roots: Roots{root, root, root, root},
	}
	for _, lane := range before.Producers {
		fence.Ends = append(fence.Ends, EndMarker{Lane: lane, Final: 3, Durable: 3})
	}
	activation := Activation{Fence: fence, Coverage: Coverage{
		Group: sel.Group, Replica: before.ID, Store: sel.Replica.Writer, Epoch: sel.Replica.Epoch,
		MapDigest: next.Digest(), Operation: next.Operation, FenceDigest: fence.Digest(),
		Frontier: Frontier{{Owner: "owner", Cursor: 4}}, Roots: fence.Roots, Required: []Requirement{req},
	}}
	return authorityFile{
		Document: next, Group: fence.Group, Replica: fence.Replica, Store: fence.Store,
		ClosedEpoch: 1, Claim: next.Operation, Fence: &fence,
		History:     []replayHistory{{Document: old, Activations: []Activation{activation}}},
		Activations: []Activation{activation},
	}, sel
}

func TestInspectAuthority(t *testing.T) {
	f, selected := authorityFixture(t)
	want := f.Fence.Digest()
	info, err := InspectAuthority(bytes.NewReader(marshal(t, f)), selected, f.Store)
	if err != nil || info.ClosedEpoch != 1 || info.FenceDigest != want || len(info.ActivationDigests) != 1 {
		t.Fatalf("inspect = %+v, err %v", info, err)
	}

	for _, tc := range []struct {
		label, diagnostic string
		change            func(*authorityFile)
	}{
		{"wrong namespace", "scope differs", func(f *authorityFile) { f.Group = "different/tenant" }},
		{"future floor", "floor or claim", func(f *authorityFile) { f.ClosedEpoch = 3 }},
		{"map advanced", "stale placement", func(f *authorityFile) { f.Document.Operation += "-advanced" }},
		{"missing history", "start at revision one", func(f *authorityFile) { f.History = nil }},
		{"damaged index", "differs from validated history", func(f *authorityFile) { f.Activations[0].Coverage.FenceDigest = "" }},
		{"missing receipts", "requires fence and coverage", func(f *authorityFile) { f.History[0].Activations = nil }},
		{"stale receipt", "stale placement", func(f *authorityFile) { f.History[0].Activations[0].Coverage.Epoch-- }},
		{"coverage gap", "frontier has gaps", func(f *authorityFile) { f.History[0].Activations[0].Coverage.Frontier[0].Cursor-- }},
		{"missing historical root", "historical coverage differs", func(f *authorityFile) { f.History[0].Activations[0].Coverage.Required = nil }},
		{"corrupt root", "invalid coverage root", func(f *authorityFile) { f.History[0].Activations[0].Coverage.Roots.Parts = "damaged" }},
		{"undrained lane", "undrained producer lane", func(f *authorityFile) { f.History[0].Activations[0].Fence.Ends[0].Durable-- }},
		{"lost local fence", "local fence differs", func(f *authorityFile) { f.Fence = nil }},
	} {
		t.Run(tc.label, func(t *testing.T) {
			var other authorityFile
			if err := json.Unmarshal(marshal(t, f), &other); err != nil {
				t.Fatal(err)
			}
			tc.change(&other)
			_, err := InspectAuthority(bytes.NewReader(marshal(t, other)), selected, f.Store)
			if err == nil || !strings.Contains(err.Error(), tc.diagnostic) {
				t.Fatalf("err = %v, want %q", err, tc.diagnostic)
			}
			if tc.diagnostic == "stale placement" && !errors.Is(err, ErrStaleEpoch) {
				t.Fatalf("err = %v, want stale error", err)
			}
		})
	}
}
