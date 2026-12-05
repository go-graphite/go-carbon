package downsize

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"
)

type retiredWindowResumeBackend struct {
	*fakeSync
	retired   bool
	requested []string
	journal   string
}

func (b *retiredWindowResumeBackend) WindowPresence(ctx context.Context, source string, names []string, w syncRange) (map[string][]syncDigest, error) {
	out, err := b.Digest(ctx, source, names, w.From, w.Until)
	if slices.Contains(names, "pending") && len(b.requested) == 0 {
		out["pending"] = []syncDigest{{Hash: syncWindowUnresolved}}
	}
	return out, err
}

func (b *retiredWindowResumeBackend) CopyWindow(ctx context.Context, source, target string, names []string, journal string, windows syncRanges) (syncCopyResult, error) {
	b.requested = append(b.requested, names...)
	if slices.Contains(names, "boundary") {
		if b.journal == "" {
			b.journal = journal
		} else if b.journal != journal {
			return syncCopyResult{}, errors.New("window copy receipt identity changed")
		}
		if !b.retired {
			// The range completed with one skipped boundary and one durable
			// success. Simulate that partial receipt at the backend boundary.
			res, err := b.fakeSync.CopyWindow(ctx, source, target, []string{"good"}, journal, windows)
			res.Failed = []string{"boundary"}
			return res, err
		}
		return b.fakeSync.CopyWindow(ctx, source, target, []string{"boundary"}, journal, windows)
	}
	if !b.retired && slices.Contains(names, "pending") {
		return syncCopyResult{Failed: []string{"pending"}}, nil
	}
	return b.fakeSync.CopyWindow(ctx, source, target, names, journal, windows)
}

func TestRetiredWindowResumeKeepsCopyReceipts(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b := &retiredWindowResumeBackend{fakeSync: newFakeSync()}
	window := syncRange{From: syncTestNow - 600, Until: syncTestNow - 120}
	for i, name := range []string{"boundary", "good", "pending"} {
		b.store(syncD1).archives[name] = []syncArchive{{Step: 60, Points: 10000}}
		b.store(syncD1).points[name] = map[int64]map[int64]float64{60: {window.From: float64(i + 1)}}
	}
	o := syncOptions{to: syncT, from: []string{syncD1}, state: t.TempDir(), batch: 3, streams: 1, noVerify: true,
		windows: syncRanges{window}, includeShort: true, now: func() time.Time { return time.Unix(syncTestNow, 0) }}
	if err := runSync(ctx, o, b); !errors.Is(err, ErrSyncResidual) {
		t.Fatalf("first copy should leave a boundary and a terminal selection: %v", err)
	}
	journal := filepath.Join(o.state, "sync.jsonl")
	before, err := os.ReadFile(journal)
	if err != nil || !bytes.Contains(before, []byte(`"kind":"window-retry-terminal"`)) {
		t.Fatal("first copy did not save its terminal frontier", err)
	}
	b.retired = true
	if err := runSync(ctx, o, b); !errors.Is(err, ErrSyncResidual) || !reflect.DeepEqual(b.copies, []string{syncD1 + " good"}) {
		t.Fatalf("unattested resume revisited copy receipts: %v %v", err, b.copies)
	}
	o.retiredDonorsAt, o.retryWindowSelections = window.Until, true
	if err := runSync(ctx, o, b); err != nil {
		t.Fatalf("retired resume: %v", err)
	}
	if !reflect.DeepEqual(b.copies, []string{syncD1 + " good", syncD1 + " boundary", syncD1 + " pending"}) {
		t.Fatalf("wrong imports after reopening: %v", b.copies)
	}
	after, err := os.ReadFile(journal)
	if err != nil || !bytes.HasPrefix(after, before) {
		t.Fatal("resume replaced original evidence", err)
	}
	o.retiredDonorsAt, o.retryWindowSelections = 0, false
	if err := runSync(ctx, o, b); err != nil || len(b.copies) != 3 {
		t.Fatalf("resolved state reopened without work: %v %v", err, b.copies)
	}
}
