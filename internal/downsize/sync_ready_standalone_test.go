package downsize

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
)

func TestReadyStandaloneMatchesIndependentProof(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		dirty   bool
		noCopy  bool
		verdict string
	}{
		{name: "clean", verdict: "READY"},
		{name: "repair", dirty: true, verdict: "READY"},
		{name: "residual", dirty: true, noCopy: true, verdict: "NOT_READY"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			type outcome struct {
				report             readyReport
				residual, receipts []byte
			}
			run := func(standalone bool) outcome {
				f, o, r := newReadyFixture(t, 110)
				if tc.dirty {
					delete(f.store(syncT).points["metric.005"][3600], syncTestNow-7200)
				}
				block := writeReadyBlock(t, o, r, true)
				args := []string{"--state", o.state, "--to", o.to, "--source", o.from[0],
					"--ready", "--ready-block", block, "--verify-batch=50", "--settle=0s", "--target-health=false"}
				if tc.noCopy {
					args = append(args, "--no-copy")
				}
				if standalone {
					args = append(args, "--ready-proof-only", "--streams=4")
				} else {
					args = append(args, "--streams=1")
				}
				c, err := parseSyncCommand(args)
				if err != nil {
					t.Fatal(err)
				}
				c.sync.now = o.now
				if standalone {
					if err := c.saveConfig(); err != nil {
						t.Fatal(err)
					}
				}
				err = runSyncReady(context.Background(), &c.sync, c.ready, f, func() error {
					if !standalone {
						// No earlier copy was requested in this comparison.
						return nil
					}
					return c.run(context.Background(), f)
				})
				if tc.noCopy {
					if !errors.Is(err, ErrSyncResidual) {
						t.Fatalf("want residual error, got %v", err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
				report := readReadyReport(t, o.state)
				if report.Verdict != tc.verdict {
					t.Fatalf("want %s, got %+v", tc.verdict, report)
				}
				state := report.ProofState
				if !standalone {
					report = readReadyReport(t, state)
				}
				if standalone {
					state = o.state
					resumed, err := parseSyncCommand([]string{"--resume", state, "--streams=2"})
					if err != nil {
						t.Fatal(err)
					}
					if err := resumed.prepareStateIntent(); err != nil {
						t.Fatal(err)
					}
					if !resumed.ready.proofOnly || resumed.ready.inputsChanged || resumed.ready.proofBlock != "" ||
						resumed.sync.state != state || !reflect.DeepEqual(resumed.sync.from, o.from) {
						t.Fatalf("standalone proof scope changed on resume: %+v", resumed.ready)
					}
					if _, err := os.Stat(filepath.Join(state, "ready-proof.json")); !errors.Is(err, os.ErrNotExist) {
						t.Fatal("standalone proof created a second scope", err)
					}
				}
				report.ProofState, report.QuarantinePath, report.PolicySkippedPath = "", "", ""
				residual, err := os.ReadFile(filepath.Join(state, "residual.json"))
				if err != nil {
					t.Fatal(err)
				}
				return outcome{report, residual, readyVerificationReceipts(t, state)}
			}
			reference := run(false)
			got := run(true)
			if !reflect.DeepEqual(got.report, reference.report) {
				t.Fatalf("reports differ\n got %+v\nwant %+v", got.report, reference.report)
			}
			if !bytes.Equal(got.residual, reference.residual) || !bytes.Equal(got.receipts, reference.receipts) {
				t.Fatalf("residuals or verification receipts differ\n got %s\nwant %s", got.receipts, reference.receipts)
			}
		})
	}
}

func readyVerificationReceipts(t *testing.T, state string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(state, "sync.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var receipts []string
	for line := range bytes.Lines(data) {
		var row syncRow
		if err := json.Unmarshal(line, &row); err != nil {
			t.Fatal(err)
		}
		if row.Kind != "verified" {
			continue
		}
		// Generation IDs, wall time and completion order vary per invocation.
		row.Identity, row.Time = "", ""
		canonical, err := json.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		receipts = append(receipts, string(canonical))
	}
	if len(receipts) == 0 {
		t.Fatal("no verification receipts")
	}
	sort.Strings(receipts)
	out, err := json.Marshal(receipts)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestReadyStandaloneOpenGapStopsBeforeStoreWork(t *testing.T) {
	t.Parallel()
	f, o, r := newReadyFixture(t, 1)
	r.proofOnly = true
	r.openGaps = []string{"cutover"}
	f.process = func(string) { t.Error("contacted a store with an open gap") }
	err := runSyncReady(context.Background(), &o, r, f, func() error {
		t.Error("ran sync with an open gap")
		return nil
	})
	report := readReadyReport(t, o.state)
	if !errors.Is(err, ErrSyncNotReady) || report.Verdict != "NOT_READY" ||
		!reflect.DeepEqual(report.Reasons, []string{"READY gap still open: cutover"}) {
		t.Fatalf("report=%+v err=%v", report, err)
	}
}
