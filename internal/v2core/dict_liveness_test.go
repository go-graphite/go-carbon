package v2core

import (
	"context"
	"fmt"
	"math"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2dict"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/internal/v2placement"
)

// dictLiveness is a one-owner ID-keyed store whose inactivity expiry
// expires names under "dead." after a minute idle and never "keep." names.
type dictLiveness struct {
	t    *testing.T
	root string
	cfg  coreConfig
	now  time.Time
	e    *Engine
}

const (
	dictLiveDead uint64 = 7 // dead.a
	dictLiveKeep uint64 = 8 // keep.b
)

func newDictLiveness(t *testing.T) *dictLiveness {
	v2part.IDKeys.Store(true)
	t.Cleanup(func() { v2part.IDKeys.Store(false) })
	t.Setenv("CORE_MERGE_WORKERS", "0")
	cfg := coreTestConfig()
	cfg.Shards, cfg.Producers, cfg.Owners = 1, 1, 1
	cfg.Rollups = true
	cfg.SealInterval = time.Hour
	l := &dictLiveness{t: t, root: t.TempDir(), cfg: cfg, now: time.Unix(1794700800, 0)}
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
	e, err := Open(l.root, l.cfg, hooks)
	if err != nil {
		l.t.Fatal(err)
	}
	if o := e.owners[0]; o.gc != nil {
		if err = o.gc.inventory.AwaitHydration(context.Background()); err != nil {
			l.t.Fatal(err)
		}
	}
	l.e = e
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

// write appends one point of each name at the store clock and seals.
func (l *dictLiveness) write(ids ...uint64) {
	l.t.Helper()
	var batches []Batch
	for _, id := range ids {
		name := map[uint64]string{dictLiveDead: "dead.a", dictLiveKeep: "keep.b"}[id]
		_, policy := rollupTestPolicy(l.t, name, "1s:1d,1m:30d", sealrollup.Average, .5)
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

// identityID is the dictionary ID the engine's identity of id holds.
func (l *dictLiveness) identityID(id uint64) (uint32, bool) {
	h := l.e.identities.lookup(id)
	if h == nil {
		return 0, false
	}
	return h.DictID()
}

func (l *dictLiveness) expiredInParts(id uint64) bool {
	l.t.Helper()
	snap := l.e.DBs()[0].NewSnapshot()
	defer snap.Close()
	expired, found := false, false
	err := scanRollups(snap, l.e.identities, func(_ RollupPolicy, m RollupMetadata, _ []sealrollup.Record) error {
		if m.ID == id {
			expired, found = m.Expired, true
		}
		return nil
	})
	if err != nil || !found {
		l.t.Fatalf("scan %d: found=%v err=%v", id, found, err)
	}
	return expired
}

// TestDictLivenessExpiry: the seal that expires a name deletes it from the
// dictionary after its part is durable; a restart neither resurrects it nor
// gives its identity the deleted ID; a revival gets a new ID that survives a
// restart, and the old ID no longer resolves. A live name keeps its ID.
func TestDictLivenessExpiry(t *testing.T) {
	l := newDictLiveness(t)
	defer l.cleanup()
	l.write(dictLiveDead, dictLiveKeep)
	old, ok := l.live("dead.a")
	keep, keepOK := l.live("keep.b")
	if !ok || !keepOK {
		t.Fatal("names not live after their first seal")
	}
	l.now = l.now.Add(2 * time.Minute)
	l.seal()
	if !l.expiredInParts(dictLiveDead) {
		t.Fatal("dead.a did not expire")
	}
	if _, ok := l.live("dead.a"); ok {
		t.Fatal("expired dead.a is live in the dictionary")
	}
	if _, ok := l.identityID(dictLiveDead); ok {
		t.Fatal("expired dead.a identity kept its deleted dictionary ID")
	}
	if id, ok := l.live("keep.b"); !ok || id != keep {
		t.Fatalf("keep.b: id=%d live=%v, want %d", id, ok, keep)
	}
	for restart := range 2 {
		l.restart()
		if _, ok := l.live("dead.a"); ok {
			t.Fatalf("restart %d resurrected dead.a in the dictionary", restart)
		}
		if _, ok := l.identityID(dictLiveDead); ok {
			t.Fatalf("restart %d gave dead.a its deleted ID", restart)
		}
		if id, ok := l.live("keep.b"); !ok || id != keep {
			t.Fatalf("restart %d: keep.b id=%d live=%v", restart, id, ok)
		}
	}
	l.write(dictLiveDead)
	revived, ok := l.live("dead.a")
	if !ok || revived <= old {
		t.Fatalf("revived dead.a: id=%d live=%v, old %d", revived, ok, old)
	}
	if id, ok := l.identityID(dictLiveDead); !ok || id != revived {
		t.Fatalf("revived identity holds %d (%v), want %d", id, ok, revived)
	}
	if l.expiredInParts(dictLiveDead) {
		t.Fatal("revived dead.a reads expired")
	}
	if _, _, ok := l.e.Dictionary().LookupID("test", v2part.Route("dead.a"), old, nil); ok {
		t.Fatal("the deleted ID still resolves after the revival")
	}
	l.restart()
	if id, ok := l.live("dead.a"); !ok || id != revived {
		t.Fatalf("after restart revived dead.a: id=%d live=%v", id, ok)
	}
	if id, ok := l.identityID(dictLiveDead); !ok || id != revived {
		t.Fatalf("after restart revived identity holds %d (%v)", id, ok)
	}
	if l.expiredInParts(dictLiveDead) {
		t.Fatal("revived dead.a reads expired after restart")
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
	dictDeleteHook = func() {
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
