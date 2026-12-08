package downsize

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSyncRetryQuarantineFreshWindowProof(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"complete", "repaired", "still-mismatched", "cancelled", "cancelled-during-read"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			cancelled := strings.HasPrefix(mode, "cancelled")
			f := newFakeSync()
			args := syncCLIArgs(t, "--window", fmt.Sprintf("gap:%d:%d", syncTestNow-7200, syncTestNow-3600), "--no-full-history", "--include-short-retention", "--settle", "0s", "--max-rounds", "2", "--streams", "1")
			c, err := parseSyncCommand(args)
			if err != nil {
				t.Fatal(err)
			}
			c.sync.now = func() time.Time { return time.Unix(syncTestNow, 0) }
			if err = os.MkdirAll(c.sync.state, 0700); err != nil {
				t.Fatal(err)
			}
			q, err := openSyncIssues(c.sync.state)
			if err != nil {
				t.Fatal(err)
			}
			original := map[string]syncIssue{}
			for name, reason := range map[string]string{"schema": "schema_step_mismatch", "round": "round_limit", "boundary": "native window copy unconverged: window boundary: incomplete source boundary bucket", "held": "nonfinite_target_conflict"} {
				if mode == "complete" && name == "held" {
					continue
				}
				for _, host := range []string{syncD1, syncT} {
					f.put(host, name, []syncArchive{{60, 180}})
				}
				f.store(syncT).points[name][60][syncTestNow-7200] = math.Copysign(0, -1)
				delete(f.store(syncT).points[name][60], syncTestNow-7140)
				if err = q.record([]syncResidual{{syncHole: syncHole{Name: name}, Reason: reason}}, "verify", false); err != nil {
					t.Fatal(err)
				}
				original[name] = q.quarantined[name]
			}
			if mode != "complete" {
				if err = q.record([]syncResidual{{syncHole: syncHole{Name: "policy"}, Reason: "policy"}}, "discover", true); err != nil {
					t.Fatal(err)
				}
			}
			if err = q.checkpoint(); err != nil {
				t.Fatal(err)
			}
			// A previous terminal COMPLETE_EXCEPT must not turn a retry into a noop.
			if err = runSync(context.Background(), c.sync, f); !errors.Is(err, ErrSyncQuarantined) {
				t.Fatal(err)
			}
			if f.digested.Load() != 0 || len(f.copies) != 0 {
				t.Fatal("default resume reopened quarantine")
			}
			retry, err := parseSyncCommand(append(args, "--retry-quarantine"))
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := retry.config.Flags["retry-quarantine"]; ok {
				t.Fatal("one-shot retry saved in config")
			}
			retry.sync.now = c.sync.now
			ctx := context.Background()
			if mode == "still-mismatched" {
				f.put(syncD1, "schema", []syncArchive{{1800, 6}})
			}
			if cancelled {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				defer cancel()
				if mode == "cancelled" {
					cancel()
				} else {
					f.cancel = cancel
					f.failAfter = 1
				}
			}
			err = runSync(ctx, retry.sync, f)
			switch mode {
			case "cancelled", "cancelled-during-read":
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			case "complete":
				if err != nil {
					t.Fatal(err)
				}
			default:
				if !errors.Is(err, ErrSyncQuarantined) {
					t.Fatal(err)
				} // held remains
			}
			got, err := openSyncIssues(c.sync.state)
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"schema", "round", "boundary"} {
				held := cancelled || mode == "still-mismatched" && name == "schema"
				if got.excluded(name) != held {
					t.Fatalf("%s excluded=%t want=%t", name, got.excluded(name), held)
				}
				if !held && math.Float64bits(f.store(syncT).points[name][60][syncTestNow-7200]) != math.Float64bits(math.Copysign(0, -1)) {
					t.Fatal("target bits changed")
				}
				if held && !sameSyncIssue(original[name], got.quarantined[name]) {
					t.Fatal("unresolved original evidence changed")
				}
			}
			if mode != "complete" && (!got.excluded("held") || !got.policyExcluded("policy")) {
				t.Fatal("retry waived unrelated exclusions")
			}
			if !cancelled {
				files, _ := filepath.Glob(filepath.Join(c.sync.state, "quarantine-retry-*", "original-quarantine.json"))
				if len(files) != 1 {
					t.Fatal("missing prior issue evidence", files)
				}
				data, _ := os.ReadFile(files[0])
				var saved []syncIssue
				if err = json.Unmarshal(data, &saved); err != nil || len(saved) != 3 {
					t.Fatalf("evidence=%s err=%v", data, err)
				}
				for _, v := range saved {
					if !sameSyncIssue(v, original[v.Name]) {
						t.Fatal("prior issue changed", v)
					}
				}
				proof, _ := os.ReadFile(filepath.Join(filepath.Dir(files[0]), "sync.jsonl"))
				if !strings.Contains(string(proof), `"kind":"verified"`) {
					t.Fatal("missing independent proof")
				}
			}
		})
	}
}

func sameSyncIssue(a, b syncIssue) bool {
	return a.Name == b.Name && a.Reason == b.Reason && a.Phase == b.Phase && a.FirstSeen.Equal(b.FirstSeen) && a.LastSeen.Equal(b.LastSeen)
}

func TestSyncRetryQuarantineResumeFlagIsOneShot(t *testing.T) {
	t.Parallel()
	c, err := parseSyncCommand(syncCLIArgs(t, "--window", "gap:100:200", "--no-full-history", "--jwt-secret", "/test/secret"))
	if err != nil {
		t.Fatal(err)
	}
	if err = c.saveConfig(); err != nil {
		t.Fatal(err)
	}
	retry, err := parseSyncCommand([]string{"--resume", c.sync.state, "--retry-quarantine"})
	if err != nil || !retry.sync.retryQuarantine {
		t.Fatalf("retry flag lost: %v", err)
	}
	if err = retry.saveConfig(); err != nil {
		t.Fatal(err)
	}
	again, err := parseSyncCommand([]string{"--resume", c.sync.state})
	if err != nil || again.sync.retryQuarantine {
		t.Fatalf("retry flag persisted: %v", err)
	}
}
