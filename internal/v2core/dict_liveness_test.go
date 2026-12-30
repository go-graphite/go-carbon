package v2core

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2dict"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/internal/v2placement"
)

// dictLiveness is a one-owner ID-keyed store whose inactivity expiry
// expires names under "dead." after a minute idle and never "keep." names.
type dictLiveness struct {
	t       *testing.T
	root    string
	cfg     coreConfig
	now     time.Time
	e       *Engine
	publish func(PendingView)
	// bound holds the packed IDs this process admitted, as a producer
	// caches them: a bound name writes without admission.
	bound map[string]uint64
}

const (
	dictLiveDead = "dead.a"
	dictLiveKeep = "keep.b"
)

func newDictLiveness(t *testing.T) *dictLiveness {
	return newDictLivenessPublishing(t, nil)
}

func newDictLivenessPublishing(t *testing.T, publish func(PendingView)) *dictLiveness {
	t.Helper()
	v2part.IDKeys.Store(true)
	t.Cleanup(func() { v2part.IDKeys.Store(false) })
	t.Setenv("CORE_MERGE_WORKERS", "0")
	cfg := coreTestConfig()
	cfg.Shards, cfg.Producers, cfg.Owners = 1, 1, 1
	cfg.Rollups = true
	cfg.SealInterval = time.Hour
	l := &dictLiveness{t: t, root: t.TempDir(), cfg: cfg, now: time.Unix(1794700800, 0), publish: publish}
	l.open()
	return l
}

func (l *dictLiveness) open() {
	l.t.Helper()
	hooks := Hooks{
		IDKeys: true,
		Now:    func() time.Time { return l.now },
		Expire: func(p RollupPolicy, _ RollupMetadata, _ time.Time) bool {
			return strings.HasPrefix(string(p.Name), "dead.")
		},
		ExpiryTTL: expiryWindow(time.Minute),
	}
	if l.publish != nil {
		hooks.PublishPending = func(_ int, pin *pebble.Snapshot, v PendingView, _ uint64, _ *RollupInventory) error {
			l.publish(v)
			if pin != nil {
				return pin.Close()
			}
			return nil
		}
	}
	e, err := Open(l.root, l.cfg, hooks)
	if err != nil {
		l.t.Fatal(err)
	}
	if o := e.owners[0]; o.gc != nil {
		if err = o.gc.inventory.AwaitHydration(context.Background()); err != nil {
			l.t.Fatal(err)
		}
	}
	l.e, l.bound = e, nil
}

func (l *dictLiveness) close() {
	l.t.Helper()
	e := l.e
	l.e = nil
	if err := e.Close(); err != nil {
		l.t.Fatal(err)
	}
}

func (l *dictLiveness) cleanup() {
	if l.e != nil {
		_ = l.e.Close()
	}
}

func (l *dictLiveness) restart() {
	l.t.Helper()
	l.close()
	l.open()
}

var dictLiveOrder uint64

// write appends one point of each name at the store clock and seals. A name
// this process has not bound is admitted first (under its packed ID); a
// bound one writes under its cached ID, as a producer does.
func (l *dictLiveness) write(names ...string) {
	l.t.Helper()
	var batches []Batch
	for _, name := range names {
		_, policy := rollupTestPolicy(l.t, name, "1s:1d,1m:30d", sealrollup.Average, .5)
		id, ok := l.bound[name]
		if !ok {
			id = writerID(l.t, l.e.identities, 0, policy)
			if !IsPackedID(id) {
				l.t.Fatalf("%s admitted under %#x, not a packed ID", name, id)
			}
			if l.bound == nil {
				l.bound = map[string]uint64{}
			}
			l.bound[name] = id
		}
		dictLiveOrder++
		batches = append(batches, Batch{ID: id, Order: dictLiveOrder, Clock: l.now.Unix(), Policy: policy, Points: []Row{{ID: id, Time: l.now.Unix() - 1, Bits: math.Float64bits(float64(dictLiveOrder)), Seq: dictLiveOrder}}})
	}
	if err := l.e.AppendBatches(0, batches, dictLiveOrder, true); err != nil {
		l.t.Fatal(err)
	}
}

// seal runs an idle seal, which applies due expiry.
func (l *dictLiveness) seal() {
	l.t.Helper()
	if err := l.e.AppendBatches(0, nil, dictLiveOrder, true); err != nil {
		l.t.Fatal(err)
	}
}

// entry is the dictionary's newest entry of name.
func (l *dictLiveness) entry(name string) (v2dict.Entry, bool) {
	return l.e.Dictionary().Lookup("test", v2part.Route(v2part.ID(name)), []byte(name))
}

func (l *dictLiveness) live(name string) (uint32, bool) {
	e, ok := l.entry(name)
	return e.ID, ok && !e.Deleted()
}

// packed is name's packed identity from its dictionary entry, deleted or
// not (no admission).
func (l *dictLiveness) packed(name string) uint64 {
	l.t.Helper()
	e, ok := l.entry(name)
	g, err := l.e.identities.GroupIndex("test")
	if !ok || err != nil {
		l.t.Fatalf("%s: no dictionary entry (%v)", name, err)
	}
	return PackID(g, v2part.Route(v2part.ID(name)), e.ID)
}

// identityID is the dictionary ID the engine's identity of name holds.
func (l *dictLiveness) identityID(name string) (uint32, bool) {
	h := l.e.identities.lookup(l.packed(name))
	if h == nil {
		return 0, false
	}
	return h.DictID()
}

// expiredInParts reports name's recovered expiry; every recovered row of
// name must carry its one packed identity.
func (l *dictLiveness) expiredInParts(name string) bool {
	l.t.Helper()
	snap := l.e.DBs()[0].NewSnapshot()
	defer snap.Close()
	expired, found := false, false
	var ids []uint64
	err := scanRollups(snap, l.e.identities, func(p RollupPolicy, m RollupMetadata, _ []sealrollup.Record) error {
		if string(p.Name) == name {
			expired, found = m.Expired, true
			ids = append(ids, m.ID)
		}
		return nil
	})
	if err != nil || !found {
		l.t.Fatalf("scan %s: found=%v err=%v", name, found, err)
	}
	if want := l.packed(name); slices.ContainsFunc(ids, func(id uint64) bool { return id != want }) {
		l.t.Fatalf("%s rows carry identities %#x, want only %#x", name, ids, want)
	}
	return expired
}

// TestDictLivenessExpiry: the seal that expires a name deletes it from the
// dictionary after its part is durable, and the name keeps its ID and
// identity; a restart does not resurrect it. A revival, by the seal of a
// producer that still holds the name's binding (in-process) or by admission
// after restarts, clears the deletion under the same ID, so the packed
// identity, the producer binding and every row stay the name's; it survives
// a restart. A live name keeps its ID.
func TestDictLivenessExpiry(t *testing.T) {
	// Give the new name a slot in the expired name's packed row page.
	var newName string
	for i := 0; ; i++ {
		newName = fmt.Sprintf("keep.new.%d", i)
		if v2part.Route(v2part.ID(newName)) == v2part.Route(dictLiveDead) {
			break
		}
	}
	for _, revive := range []string{"in-process", "after-restart"} {
		t.Run(revive, func(t *testing.T) {
			var mu sync.Mutex
			fresh := make(map[uint64]bool)
			l := newDictLivenessPublishing(t, func(v PendingView) {
				mu.Lock()
				defer mu.Unlock()
				v.NewNames(func(_, id uint64) { fresh[id] = true })
			})
			defer l.cleanup()
			checkFresh := func(want ...uint64) {
				t.Helper()
				mu.Lock()
				defer mu.Unlock()
				if len(fresh) != len(want) || slices.ContainsFunc(want, func(id uint64) bool { return !fresh[id] }) {
					t.Fatalf("published fresh IDs %v, want %v", fresh, want)
				}
				clear(fresh)
			}
			l.write(dictLiveDead, dictLiveKeep)
			checkFresh(l.packed(dictLiveDead), l.packed(dictLiveKeep))
			old, ok := l.live("dead.a")
			keep, keepOK := l.live("keep.b")
			if !ok || !keepOK {
				t.Fatal("names not live after their first seal")
			}
			identity := l.packed("dead.a")
			l.now = l.now.Add(2 * time.Minute)
			l.seal()
			check := func(when string) {
				t.Helper()
				if !l.expiredInParts(dictLiveDead) {
					t.Fatalf("%s: dead.a did not expire", when)
				}
				if e, ok := l.entry("dead.a"); !ok || !e.Deleted() || e.ID != old {
					t.Fatalf("%s: expired dead.a entry %+v %v, want deleted ID %d", when, e, ok, old)
				}
				if id, ok := l.identityID(dictLiveDead); !ok || id != old {
					t.Fatalf("%s: expired dead.a identity holds %d (%v), want %d", when, id, ok, old)
				}
				if id, ok := l.live("keep.b"); !ok || id != keep {
					t.Fatalf("%s: keep.b id=%d live=%v, want %d", when, id, ok, keep)
				}
			}
			check("after expiry")
			if revive == "after-restart" {
				for restart := range 2 {
					l.restart()
					check(fmt.Sprintf("restart %d", restart))
				}
			} else if _, bound := l.bound["dead.a"]; !bound {
				t.Fatal("the producer binding of dead.a was dropped")
			}
			l.write(dictLiveDead, newName)
			newID := l.packed(newName)
			revivedSlot := l.e.ApplicationPolicy(identity).slot
			newSlot := l.e.ApplicationPolicy(newID).slot
			if revivedSlot>>8 != newSlot>>8 || revivedSlot == newSlot {
				t.Fatalf("expected distinct slots in one packed page, got %d and %d", revivedSlot, newSlot)
			}
			checkFresh(newID)
			revived := func(when string) {
				t.Helper()
				if id, ok := l.live("dead.a"); !ok || id != old {
					t.Fatalf("%s: revived dead.a id=%d live=%v, want its ID %d", when, id, ok, old)
				}
				if got := l.packed("dead.a"); got != identity {
					t.Fatalf("%s: revived dead.a identity %#x, want %#x", when, got, identity)
				}
				if id, ok := l.identityID(dictLiveDead); !ok || id != old {
					t.Fatalf("%s: revived identity holds %d (%v), want %d", when, id, ok, old)
				}
				if l.expiredInParts(dictLiveDead) {
					t.Fatalf("%s: revived dead.a reads expired", when)
				}
				if name, _, ok := l.e.Dictionary().LookupID("test", v2part.Route("dead.a"), old, nil); !ok || string(name) != "dead.a" {
					t.Fatalf("%s: ID %d resolves to %q (%v)", when, old, name, ok)
				}
			}
			revived("after the revival")
			l.restart()
			revived("after restart")
		})
	}
}

// TestDictLivenessKillBeforeDelete: a SIGKILL after the expiry part is
// durable and before the dictionary delete is durable (the child stops in
// the dictionary's pre-delete hook) leaves dead.a live in the dictionary;
// recovery deletes it, and a restart keeps it deleted.
func TestDictLivenessKillBeforeDelete(t *testing.T) {
	if root := os.Getenv("V2_DICTLIVE_KILL_ROOT"); root != "" {
		dictLivenessChild(t, root)
		return
	}
	l := newDictLiveness(t)
	l.write(dictLiveDead, dictLiveKeep)
	l.close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestDictLivenessKillBeforeDelete$", "-test.v")
	cmd.Env = append(os.Environ(), "V2_DICTLIVE_KILL_ROOT="+l.root, fmt.Sprintf("V2_DICTLIVE_CURSOR=%d", dictLiveOrder))
	out, _ := cmd.CombinedOutput()
	if !strings.Contains(string(out), "EXPIRY_DURABLE") {
		t.Fatalf("child did not reach the expiry: %s", out)
	}
	l.now = l.now.Add(2 * time.Minute)
	l.open()
	defer l.cleanup()
	if !l.expiredInParts(dictLiveDead) {
		t.Fatal("dead.a expiry part not durable after the kill")
	}
	if _, ok := l.live("dead.a"); ok {
		t.Fatal("recovery left expired dead.a live in the dictionary")
	}
	if _, ok := l.live("keep.b"); !ok {
		t.Fatal("keep.b lost")
	}
	l.restart()
	if _, ok := l.live("dead.a"); ok {
		t.Fatal("dead.a live after a second restart")
	}
}

// dictLivenessChild expires dead.a and is killed in dictDeleteExpired before
// the dictionary delete reaches the log.
func dictLivenessChild(t *testing.T, root string) {
	v2part.IDKeys.Store(true)
	cfg := coreTestConfig()
	cfg.Shards, cfg.Producers, cfg.Owners = 1, 1, 1
	cfg.Rollups = true
	cfg.SealInterval = time.Hour
	l := &dictLiveness{t: t, root: root, cfg: cfg, now: time.Unix(1794700800, 0).Add(2 * time.Minute)}
	dictLiveOrder, _ = strconv.ParseUint(os.Getenv("V2_DICTLIVE_CURSOR"), 10, 64)
	dictDeleteHook = func() bool {
		os.Stdout.WriteString("EXPIRY_DURABLE\n")
		p, _ := os.FindProcess(os.Getpid())
		_ = p.Kill()
		select {}
	}
	l.open()
	l.seal()
	t.Fatal("child survived its kill")
}

// TestDictLivenessMoveOut: retiring a moved-out part deletes the names of
// its vshards from the dictionary once the retirement succeeds; names of
// other vshards and groups stay live, and a refused retirement deletes none.
func TestDictLivenessMoveOut(t *testing.T) {
	old, next, a := gcMoveCertificate(t)
	authority, err := v2placement.OpenAuthority(t.TempDir(), old, a.Fence.Group, a.Fence.Replica, a.Fence.Store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = authority.Fence(context.Background(), next.Operation, a.Fence.Ends, func() (v2placement.Frontier, v2placement.Roots, error) { return a.Fence.Frontier, a.Fence.Roots, nil }); err != nil {
		t.Fatal(err)
	}
	if err = authority.Adopt(next, []v2placement.Activation{a}); err != nil {
		t.Fatal(err)
	}
	db, g := gcFixture(t, t.TempDir())
	defer db.Close()
	d := gcPart(t, g, a.Fence.Group, 1, 100)
	dict, err := v2dict.Open(t.TempDir(), v2dict.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer dict.Close()
	moved := v2part.Route("fixture.metric")
	stay := "stay.metric"
	for v2part.Route(v2part.ID(stay)) == moved {
		stay += "x"
	}
	names := []v2dict.NewName{
		{Group: a.Fence.Group, VShard: moved, Name: "fixture.metric"},
		{Group: a.Fence.Group, VShard: v2part.Route(v2part.ID(stay)), Name: stay},
		{Group: "other", VShard: moved, Name: "fixture.metric"},
	}
	if err = dict.AppendBatch(names); err != nil {
		t.Fatal(err)
	}
	e := &coreEngine{owners: []*coreOwner{{gc: g}}, identities: &PolicyCatalog{}}
	e.identities.dict.Store(dict)
	live := func(group string, vs uint16, name string) bool {
		en, ok := dict.Lookup(group, vs, []byte(name))
		return ok && !en.Deleted()
	}
	bad := a
	bad.Coverage.FenceDigest = ""
	if err = e.RetireMovedParts(0, []v2part.Digest{d.SHA256}, old, next, bad, authority); err == nil {
		t.Fatal("copy without fence accepted")
	}
	if !live(a.Fence.Group, moved, "fixture.metric") {
		t.Fatal("a refused retirement deleted the moved name")
	}
	if err = e.RetireMovedParts(0, []v2part.Digest{d.SHA256}, old, next, a, authority); err != nil {
		t.Fatal(err)
	}
	if live(a.Fence.Group, moved, "fixture.metric") {
		t.Fatal("moved-out name still live in the dictionary")
	}
	if !live(a.Fence.Group, v2part.Route(v2part.ID(stay)), stay) || !live("other", moved, "fixture.metric") {
		t.Fatal("move-out deleted a name outside the moved vshard of the group")
	}
}

// TestDictLivenessKillAfterDeleteAndAdmission SIGKILLs a store after its
// seal deleted expired dead.a and a later admission wrote fresh.c to the
// dictionary log without an fsync, then tears the log's tail. Restart must
// keep dead.a deleted under its ID, keep keep.b's ID, find fresh.c under the
// ID admission gave it (the written record survives the kill), and revive
// dead.a under its own ID.
func TestDictLivenessKillAfterDeleteAndAdmission(t *testing.T) {
	if root := os.Getenv("V2_DICTLIVE_KILL2_ROOT"); root != "" {
		v2part.IDKeys.Store(true)
		cfg := coreTestConfig()
		cfg.Shards, cfg.Producers, cfg.Owners = 1, 1, 1
		cfg.Rollups = true
		cfg.SealInterval = time.Hour
		l := &dictLiveness{t: t, root: root, cfg: cfg, now: time.Unix(1794700800, 0).Add(2 * time.Minute)}
		dictLiveOrder, _ = strconv.ParseUint(os.Getenv("V2_DICTLIVE_CURSOR"), 10, 64)
		l.open()
		l.seal() // expires dead.a: the delete is synced after the part
		if _, ok := l.live("dead.a"); ok {
			t.Fatal("child: dead.a not deleted by its expiry seal")
		}
		_, policy := rollupTestPolicy(t, "fresh.c", "1s:1d,1m:30d", sealrollup.Average, .5)
		gen := l.e.Dictionary().Generation()
		writerID(t, l.e.identities, 0, policy)
		// The producer's drain writes admitted names without an fsync.
		if err := l.e.Dictionary().Write(); err != nil {
			t.Fatal(err)
		}
		id, ok := l.identityID("fresh.c")
		if !ok || l.e.Dictionary().Generation() != gen {
			t.Fatalf("child: admission id=%d ok=%v, or it fsynced", id, ok)
		}
		fmt.Printf("ADMITTED %d\n", id)
		p, _ := os.FindProcess(os.Getpid())
		_ = p.Kill()
		select {}
	}
	l := newDictLiveness(t)
	l.write(dictLiveDead, dictLiveKeep)
	old, okOld := l.live("dead.a")
	keep, okKeep := l.live("keep.b")
	if !okOld || !okKeep {
		t.Fatal("names not live after their first seal")
	}
	l.close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestDictLivenessKillAfterDeleteAndAdmission$", "-test.v")
	cmd.Env = append(os.Environ(), "V2_DICTLIVE_KILL2_ROOT="+l.root, fmt.Sprintf("V2_DICTLIVE_CURSOR=%d", dictLiveOrder))
	out, err := cmd.CombinedOutput()
	var freshID uint64
	for _, line := range strings.Split(string(out), "\n") {
		if f := strings.Fields(line); len(f) == 2 && f[0] == "ADMITTED" {
			freshID, _ = strconv.ParseUint(f[1], 10, 32)
		}
	}
	exit := &exec.ExitError{}
	if !strings.Contains(string(out), "ADMITTED") || !errors.As(err, &exit) || !exit.Sys().(syscall.WaitStatus).Signaled() {
		t.Fatalf("child did not admit and die by SIGKILL (%v): %s", err, out)
	}
	logs, _ := filepath.Glob(filepath.Join(storeDictDir(l.root), "*.log"))
	if len(logs) == 0 {
		t.Fatal("no dictionary log")
	}
	slices.Sort(logs)
	f, err := os.OpenFile(logs[len(logs)-1], os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.Write([]byte{60, 0, 0, 0, 1, 2, 3, 4, 9, 0, 't', 'e'}); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	l.now = l.now.Add(2 * time.Minute)
	l.open()
	defer l.cleanup()
	check := func(when string) {
		t.Helper()
		if !l.expiredInParts(dictLiveDead) {
			t.Fatalf("%s: dead.a expiry part lost", when)
		}
		if e, ok := l.entry("dead.a"); !ok || !e.Deleted() || e.ID != old {
			t.Fatalf("%s: dead.a entry %+v %v, want deleted ID %d", when, e, ok, old)
		}
		if id, ok := l.identityID(dictLiveDead); !ok || id != old {
			t.Fatalf("%s: dead.a identity holds %d (%v), want %d", when, id, ok, old)
		}
		if id, ok := l.live("keep.b"); !ok || id != keep {
			t.Fatalf("%s: keep.b id=%d live=%v, want %d", when, id, ok, keep)
		}
		if id, ok := l.live("fresh.c"); !ok || uint64(id) != freshID {
			t.Fatalf("%s: fresh.c id=%d live=%v, want %d", when, id, ok, freshID)
		}
	}
	check("after the kill")
	l.restart()
	check("after a clean restart")
	l.write(dictLiveDead)
	if revived, ok := l.live("dead.a"); !ok || revived != old {
		t.Fatalf("revived dead.a: id=%d live=%v, want its ID %d", revived, ok, old)
	}
	if l.expiredInParts(dictLiveDead) {
		t.Fatal("revived dead.a reads expired")
	}
}
