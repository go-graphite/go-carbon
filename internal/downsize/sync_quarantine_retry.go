package downsize

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// retryQuarantinedWindows keeps the root exclusions until a fresh named child
// has verified the original windows against the original ordered donors. The
// child never inherits excluded receipts, READY state, or mutation frontiers.
// A crash can leave extra evidence, but cannot waive an unverified exclusion.
func retryQuarantinedWindows(ctx context.Context, o syncOptions, b syncBackend) error {
	if !o.retryQuarantine {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(o.windows) == 0 || o.fullHistory || o.noCopy || o.noVerify {
		return errors.New("--retry-quarantine requires windows-only sync with copying and verification enabled")
	}
	q := o.issues
	if err := q.checkpoint(); err != nil {
		return err
	}
	q.mu.Lock()
	var before []syncIssue
	for _, issue := range q.quarantined {
		if issue.Phase != "verify" {
			continue
		}
		switch issue.Reason {
		case "schema_step_mismatch", "round_limit", "native window copy unconverged: window boundary: incomplete source boundary bucket":
			before = append(before, issue)
		}
	}
	q.mu.Unlock()
	if len(before) == 0 {
		return nil
	}
	sort.Slice(before, func(i, j int) bool { return before[i].Name < before[j].Name })
	var names []string
	for _, issue := range before {
		names = append(names, issue.Name)
	}
	// Each explicit retry is a new observation, including after a cancelled or
	// unsuccessful attempt. Retain every prior attempt beside the root journal.
	state, err := os.MkdirTemp(o.state, "quarantine-retry-")
	if err != nil {
		return err
	}
	if err = syncDirectory(o.state); err != nil {
		return err
	}
	if err = atomicStateJSON(filepath.Join(state, "original-quarantine.json"), before); err != nil {
		return err
	}
	data := []byte(strings.Join(names, "\n") + "\n")
	path := filepath.Join(state, "names.txt")
	if err = atomicSyncConfigFile(path, data); err != nil {
		return err
	}
	digest := sha256.Sum256(data)
	repair := o
	repair.retryQuarantine = false
	repair.issues = nil
	repair.state, repair.namesFile, repair.namesHash = state, path, fmt.Sprintf("%x", digest)
	repair.sampleEvery = 1
	repair.restartWindow = false
	event("sync_quarantine_retry", map[string]any{"state": state, "names": len(names), "original_quarantine": filepath.Join(state, "original-quarantine.json")})
	err = runSync(ctx, repair, b)
	if err != nil && !errors.Is(err, ErrSyncQuarantined) {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	checked, err := openSyncIssues(state)
	if err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	resolved := map[string]bool{}
	for _, issue := range before {
		if !checked.excluded(issue.Name) {
			resolved[issue.Name] = true
		}
	}
	// Store a closeout linking every removed entry to its fresh proof before
	// replacing the root snapshot. The root delta journal was retired above.
	if err = atomicStateJSON(filepath.Join(state, "resolved.json"), resolved); err != nil {
		return err
	}
	next := make([]syncIssue, 0, len(q.quarantined))
	for name, issue := range q.quarantined {
		if !resolved[name] {
			next = append(next, issue)
		}
	}
	sort.Slice(next, func(i, j int) bool { return next[i].Name < next[j].Name })
	if err = atomicStateJSON(filepath.Join(q.state, "quarantine.json"), next); err != nil {
		return err
	}
	for name := range resolved {
		delete(q.quarantined, name)
	}
	event("sync_quarantine_retried", map[string]any{"state": state, "resolved": len(resolved), "remaining": len(before) - len(resolved)})
	return nil
}
