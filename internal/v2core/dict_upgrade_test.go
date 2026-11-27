package v2core

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

const dictLiveDead2 = "dead.c"

// headStore writes dead.a, dead.c and keep.b and expires both dead names the
// way restart version 3 did: the expiry is in the parts, and the dictionary
// never deletes them. It returns the store closed, with its parts' digest.
func headStore(t *testing.T) (*dictLiveness, [32]byte) {
	l := newDictLiveness(t)
	l.write(dictLiveDead, dictLiveKeep, dictLiveDead2)
	dictDeleteHook = func() bool { return true }
	l.now = l.now.Add(2 * time.Minute)
	l.seal()
	dictDeleteHook = nil
	for _, name := range []string{dictLiveDead, dictLiveDead2} {
		if !l.expiredInParts(name) {
			t.Fatalf("%s did not expire", name)
		}
	}
	for _, name := range []string{"dead.a", "dead.c", "keep.b"} {
		if _, ok := l.live(name); !ok {
			t.Fatalf("head state: %s is not live in the dictionary", name)
		}
	}
	sum := l.partsDigest()
	l.close()
	return l, sum
}

// openUnhydrated opens the store as the daemon does before any reader:
// owners stay unhydrated, so only ReconcileDictionary runs their recovery.
func (l *dictLiveness) openUnhydrated() {
	l.t.Helper()
	hooks := Hooks{IDKeys: true, Now: func() time.Time { return l.now }}
	e, err := Open(l.root, l.cfg, hooks)
	if err != nil {
		l.t.Fatal(err)
	}
	l.e = e
}

// listed is the dictionary discovery of carbon (dictNames): the live names
// with prefix, which both the startup publication ("") and an early find use.
func (l *dictLiveness) listed(prefix string) []string {
	live, _ := l.e.Dictionary().Names(1, []byte(prefix))
	var out []string
	for _, names := range live {
		out = append(out, names...)
	}
	slices.Sort(out)
	return out
}

// partsDigest hashes every recovered name's policy, metadata and records:
// the inputs of its renders.
func (l *dictLiveness) partsDigest() [32]byte {
	l.t.Helper()
	snap := l.e.DBs()[0].NewSnapshot()
	defer snap.Close()
	var lines []string // scan order is not stable
	err := scanRollups(snap, l.e.identities, func(p RollupPolicy, m RollupMetadata, records []sealrollup.Record) error {
		lines = append(lines, fmt.Sprintf("%s|%+v|%+v\n", p.Name, m, records))
		return nil
	})
	if err != nil {
		l.t.Fatal(err)
	}
	slices.Sort(lines)
	return sha256.Sum256([]byte(strings.Join(lines, "")))
}

func (l *dictLiveness) checkUpgraded(when string, keep uint32) {
	l.t.Helper()
	for _, prefix := range []string{"", "dead.", "dead.a", "keep."} {
		for _, name := range l.listed(prefix) {
			if strings.HasPrefix(name, "dead.") {
				l.t.Fatalf("%s: discovery with prefix %q lists expired %s", when, prefix, name)
			}
		}
	}
	if got := l.listed(""); !slices.Equal(got, []string{"keep.b"}) {
		l.t.Fatalf("%s: discovery lists %v, want [keep.b]", when, got)
	}
	if id, ok := l.live("keep.b"); !ok || id != keep {
		l.t.Fatalf("%s: keep.b id=%d live=%v, want %d", when, id, ok, keep)
	}
}

// TestDictUpgradeFromHeadStore: a store whose expired names are still live
// dictionary entries (restart version 3) is reconciled at open: discovery
// (the startup listing and an early find's prefix) omits them before any
// owner is hydrated by a reader, after hydration and after a restart; the
// parts and so the renders are unchanged; a revival keeps the name's ID.
func TestDictUpgradeFromHeadStore(t *testing.T) {
	l, before := headStore(t)
	defer l.cleanup()
	l.openUnhydrated()
	keep, _ := l.live("keep.b")
	if err := l.e.ReconcileDictionary(); err != nil {
		t.Fatal(err)
	}
	l.checkUpgraded("after reconcile, before readers", keep)
	if err := l.e.owners[0].gc.inventory.AwaitHydration(context.Background()); err != nil {
		t.Fatal(err)
	}
	l.checkUpgraded("after hydration", keep)
	if got := l.partsDigest(); got != before {
		t.Fatal("reconciliation changed the parts")
	}
	l.close()
	l.openUnhydrated()
	l.checkUpgraded("after restart", keep)
	l.close()
	l.open()
	old, _ := l.entry("dead.a")
	l.write(dictLiveDead)
	if id, ok := l.live("dead.a"); !ok || id != old.ID {
		t.Fatalf("revived dead.a: id=%d live=%v, want its ID %d", id, ok, old.ID)
	}
	if l.expiredInParts(dictLiveDead) || !l.expiredInParts(dictLiveDead2) {
		t.Fatal("revival changed expiry")
	}
}

// TestDictUpgradeKillMidReconcile: SIGKILL between the reconciliation's
// first and second delete; the next open reconciles the rest and converges.
func TestDictUpgradeKillMidReconcile(t *testing.T) {
	if root := os.Getenv("V2_DICTUPGRADE_KILL_ROOT"); root != "" {
		dictUpgradeChild(t, root)
		return
	}
	l, before := headStore(t)
	defer l.cleanup()
	cmd := exec.Command(os.Args[0], "-test.run=^TestDictUpgradeKillMidReconcile$", "-test.v")
	cmd.Env = append(os.Environ(), "V2_DICTUPGRADE_KILL_ROOT="+l.root)
	out, _ := cmd.CombinedOutput()
	if !strings.Contains(string(out), "SECOND_DELETE") {
		t.Fatalf("child did not reach the second delete: %s", out)
	}
	l.openUnhydrated()
	keep, _ := l.live("keep.b")
	if err := l.e.ReconcileDictionary(); err != nil {
		t.Fatal(err)
	}
	l.checkUpgraded("after the kill and a second reconcile", keep)
	if got := l.partsDigest(); got != before {
		t.Fatal("reconciliation changed the parts")
	}
	l.close()
	l.openUnhydrated()
	l.checkUpgraded("after restart", keep)
}

// dictUpgradeChild reconciles and is killed before its second delete.
func dictUpgradeChild(t *testing.T, root string) {
	v2part.IDKeys.Store(true)
	cfg := coreTestConfig()
	cfg.Shards, cfg.Producers, cfg.Owners = 1, 1, 1
	cfg.Rollups = true
	cfg.SealInterval = time.Hour
	l := &dictLiveness{t: t, root: root, cfg: cfg, now: time.Unix(1794700800, 0).Add(2 * time.Minute)}
	calls := 0
	dictDeleteHook = func() bool {
		if calls++; calls == 2 {
			_ = l.e.Dictionary().Write() // the first delete reaches the log
			os.Stdout.WriteString("SECOND_DELETE\n")
			p, _ := os.FindProcess(os.Getpid())
			_ = p.Kill()
			select {}
		}
		return false
	}
	l.openUnhydrated()
	_ = l.e.ReconcileDictionary()
	t.Fatal("child survived its kill")
}
