package downsize

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// verifyAudit is a one-shot content comparison. It creates no store-side proof
// scopes and cannot copy, fill, quarantine, delete, or establish READY.
type verifyAuditResult struct {
	Names          int      `json:"names"`
	Dirty          []string `json:"dirty"`
	CleanBuckets   int64    `json:"clean_buckets"`
	DirtyBuckets   int64    `json:"dirty_buckets"`
	NamesPerSecond float64  `json:"names_per_second"`
	Scan           bool     `json:"scan"`
	From           int64    `json:"from"`
	Until          int64    `json:"until"`
}

func commandVerify(ctx context.Context, args []string) error {
	return verifyAuditMain(ctx, args, os.Stdout)
}

func verifyAuditMain(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("storectl verify", flag.ContinueOnError)
	target := fs.String("to", "", "target buckyd origin")
	var donors originList
	fs.Var(&donors, "from", "donor buckyd origins (repeat or comma-separate)")
	namesPath := fs.String("names", "", "fixed sorted unique text name sample")
	namesOut := fs.String("names-out", "", "save selected names for the comparison run")
	sample := fs.Int("sample-size", 1024, "select at most this many names from each donor's catalog prefix; maximum 65536 total")
	prefix := fs.String("prefix", "", "catalog prefix for sampling")
	noScan := fs.Bool("no-scan-digest", false, "use existing per-name digest and point comparison")
	var windows syncRanges
	fs.Var(&windows, "window", "FROM:UNTIL Unix seconds (exactly one window)")
	carbonPort := fs.Int("carbonserver-port", 8080, "carbonserver read port")
	tokenEnv := fs.String("token-env", "BUCKYD_TOKEN", "environment variable containing buckyd token")
	secret := fs.String("jwt-secret", "", "optional local buckyd signing secret; otherwise use --token-env")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || *target == "" || len(donors) == 0 || len(donors) > 63 || len(windows) != 1 || *sample < 1 || *sample > syncScanMaxNames {
		return errors.New("verify requires --to, --from, one --window, and 1..65536 sample-size")
	}
	live := syncLiveOptions{noCopy: true, carbonPort: *carbonPort, tokenEnv: *tokenEnv, hostWait: time.Minute}
	live.authOrigins = append([]string{*target}, donors...)
	if *secret != "" {
		live.auth = &hostTokenCache{readSecret: func() ([]byte, error) { return os.ReadFile(*secret) }}
		if _, err := live.auth.get(*secret); err != nil {
			return err
		}
	}
	b := newSyncLiveBackend(live)
	defer b.client.CloseIdleConnections()
	defer b.m.client.CloseIdleConnections()
	var names []string
	if *namesPath != "" {
		if _, err := readSyncNames(*namesPath); err != nil {
			return err
		}
		f, err := os.Open(*namesPath)
		if err != nil {
			return err
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 4096), 8<<20)
		for sc.Scan() {
			names = append(names, sc.Text())
		}
		err = sc.Err()
		f.Close()
		if err != nil {
			return err
		}
	} else {
		selected := map[string]bool{}
		for _, source := range donors {
			after := ""
			for taken := 0; taken < *sample; {
				page, err := b.List(ctx, source, *prefix, after, min(500, *sample-taken))
				if err != nil {
					return err
				}
				if len(page) == 0 {
					break
				}
				for _, n := range page {
					selected[n] = true
				}
				taken += len(page)
				if page[len(page)-1] <= after {
					return errors.New("catalog made no progress")
				}
				after = page[len(page)-1]
			}
		}
		for n := range selected {
			names = append(names, n)
		}
		sort.Strings(names)
		if len(names) > *sample {
			names = names[:*sample]
		}
	}
	if len(names) == 0 || len(names) > syncScanMaxNames {
		return errors.New("verify needs 1..65536 names")
	}
	if *namesOut != "" {
		if err := os.WriteFile(*namesOut, []byte(strings.Join(names, "\n")+"\n"), 0600); err != nil {
			return err
		}
	}
	result, err := runVerifyAudit(ctx, b, *target, donors, names, windows[0], !*noScan)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(result)
}

func runVerifyAudit(ctx context.Context, b *syncLiveBackend, target string, donors, names []string, w syncRange, scan bool) (verifyAuditResult, error) {
	result := verifyAuditResult{Names: len(names), Dirty: []string{}, Scan: scan, From: w.From, Until: w.Until}
	// The scan's normal journal is local and temporary; it is never a READY receipt.
	dir, err := os.MkdirTemp("", "storectl-verify-")
	if err != nil {
		return result, err
	}
	defer os.RemoveAll(dir)
	j, err := openSyncJournal(filepath.Join(dir, "scan.jsonl"), "read-only-audit")
	if err != nil {
		return result, err
	}
	defer j.close()
	s := &syncer{o: syncOptions{to: target, from: donors, noCopy: true}, b: b, j: j}
	s.scan.perName = map[[2]int64]bool{}
	for _, n := range names {
		s.masks.Store(n, (uint64(1)<<uint(len(donors)))-1)
	}
	if scan {
		for _, origin := range append([]string{target}, donors...) {
			ok, e := b.ScanCapable(ctx, origin)
			if e != nil {
				return result, e
			}
			if !ok {
				return result, fmt.Errorf("scan unavailable on %s", origin)
			}
		}
	}
	started := time.Now()
	pending := names
	if scan {
		clean, e := s.scanWindow(ctx, 1, names, w)
		if e != nil {
			return result, e
		}
		pending = nil
		for _, n := range names {
			if !clean[n] {
				pending = append(pending, n)
			}
		}
	}
	dirty := map[string]bool{}
	for lo := 0; lo < len(pending); lo += 500 {
		var row syncRow
		if err := s.checkWindow(ctx, &row, pending[lo:min(lo+500, len(pending))], nil, w); err != nil {
			return result, err
		}
		if len(row.Skipped) > 0 {
			return result, fmt.Errorf("incomplete audit: %v", row.Skipped)
		}
		for _, hole := range row.Holes {
			dirty[hole.Name] = true
		}
	}
	for n := range dirty {
		result.Dirty = append(result.Dirty, n)
	}
	sort.Strings(result.Dirty)
	result.NamesPerSecond = float64(len(names)) / time.Since(started).Seconds()
	result.CleanBuckets, result.DirtyBuckets = s.scan.clean.Load(), s.scan.dirty.Load()
	return result, nil
}
