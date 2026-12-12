package downsize

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const readySampleJournal = "ready-sample.jsonl"

type readySampleReceipt struct {
	Cohort   int                   `json:"cohort"`
	Name     string                `json:"name"`
	Counts   map[string]readyCount `json:"counts"`
	Failures []readySampleFailure  `json:"failures,omitempty"`
}

func newReadySampleReceipt() readySampleReceipt {
	return readySampleReceipt{Counts: map[string]readyCount{}}
}

func (r *readySampleReceipt) add(key string, w syncRange, name string, row readyCount, failure readySampleFailure) {
	count := r.Counts[key]
	count.add(row)
	r.Counts[key] = count
	if row.failed() {
		failure.Gate, failure.Window, failure.Name = key, w, name
		r.Failures = append(r.Failures, failure)
	}
}

type readySampleCheckpoint struct {
	plan     readySamplePlan
	file     *os.File
	next     []int
	sample   map[string]bool
	counts   map[string]readyCount
	failures []readySampleFailure
}

// Tie receipts to the proof and process fence that produced them. Rolling
// read-back and retained-history windows use the time frozen in the plan.
func readySampleKey(o syncOptions, r syncReadyOptions, state string, report *readyReport) (string, error) {
	scope, err := readyScopeKey(o, r)
	if err != nil {
		return "", err
	}
	processes := make(map[string]float64, len(report.Processes))
	for store, process := range report.Processes {
		processes[store] = process.Start
	}
	type stamp struct{ Size, Modified int64 }
	files := map[string]stamp{}
	for _, file := range []string{
		filepath.Join(state, "union.tsv"),
		filepath.Join(state, "sync.jsonl"),
		filepath.Join(o.state, "sync.jsonl"),
		filepath.Join(o.state, "verification-scope.json"),
		filepath.Join(o.state, "quarantine.json.jsonl"),
		filepath.Join(o.state, "policy-skipped.json.jsonl"),
	} {
		st, err := os.Stat(file)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return "", err
		}
		files[file] = stamp{st.Size(), st.ModTime().UnixNano()}
	}
	q, p := o.issues.counts()
	return gapfillKey([]any{2, scope, state, files, processes, report.Windows, r.recheck, q, p})
}

// The first line is an atomic plan followed by one receipt per completed
// name and cohort. The READY lock serializes writers. Appends are visible
// immediately on process resume, with periodic fsyncs and a final sync before
// publishing the report to bound loss on a machine crash.
func openReadySample(ctx context.Context, o syncOptions, r syncReadyOptions, b syncReadyBackend, state string, report *readyReport) (*readySampleCheckpoint, error) {
	key, err := readySampleKey(o, r, state, report)
	if err != nil {
		return nil, err
	}
	path := filepath.Join(o.state, readySampleJournal)
	cp, err := replayReadySample(path, key, len(o.from))
	if err != nil || cp != nil {
		return cp, err
	}
	plan, err := planReadySample(ctx, o, r, b, state, key, report.Sample)
	if err != nil {
		return nil, err
	}
	if err := atomicStateJSON(path, plan); err != nil {
		return nil, err
	}
	return replayReadySample(path, key, len(o.from))
}

func replayReadySample(path, key string, donors int) (out *readySampleCheckpoint, err error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() {
		if out == nil {
			f.Close()
		}
	}()
	read := bufio.NewReader(f)
	header, err := read.ReadBytes('\n')
	if err != nil {
		return nil, fmt.Errorf("%s sample plan: %w", path, err)
	}
	cp := &readySampleCheckpoint{file: f}
	if err := json.Unmarshal(header, &cp.plan); err != nil {
		return nil, fmt.Errorf("%s sample plan: %w", path, err)
	}
	if cp.plan.Key != key {
		return nil, nil
	}
	if len(cp.plan.Donors) != donors {
		return nil, fmt.Errorf("%s: sample plan donor count changed", path)
	}
	for _, donor := range cp.plan.Donors {
		if donor.Baseline < 0 || donor.Baseline > len(donor.Names) {
			return nil, fmt.Errorf("%s: invalid sample baseline", path)
		}
	}
	cp.next = make([]int, donors+1)
	cp.sample = make(map[string]bool, len(cp.plan.Baseline))
	for _, name := range cp.plan.Baseline {
		cp.sample[name] = true
	}
	cp.counts = map[string]readyCount{}
	good := int64(len(header))
	for {
		line, err := read.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			// A killed writer can leave one incomplete final receipt.
			if len(line) > 0 {
				if err := f.Truncate(good); err != nil {
					return nil, err
				}
			}
			break
		}
		if err != nil {
			return nil, err
		}
		var row readySampleReceipt
		if err := json.Unmarshal(line, &row); err != nil {
			return nil, fmt.Errorf("%s sample receipt at %d: %w", path, good, err)
		}
		if err := cp.apply(row); err != nil {
			return nil, fmt.Errorf("%s sample receipt at %d: %w", path, good, err)
		}
		good += int64(len(line))
	}
	if _, err := f.Seek(good, io.SeekStart); err != nil {
		return nil, err
	}
	return cp, nil
}

func (c *readySampleCheckpoint) apply(row readySampleReceipt) error {
	if row.Cohort < 0 || row.Cohort >= len(c.next) {
		return fmt.Errorf("invalid sample cohort %d", row.Cohort)
	}
	names := c.plan.Target
	if row.Cohort < len(c.plan.Donors) {
		names = c.plan.Donors[row.Cohort].Names
	}
	next := c.next[row.Cohort]
	if next >= len(names) || names[next] != row.Name {
		return fmt.Errorf("unexpected sample name %q at cohort %d position %d", row.Name, row.Cohort, next)
	}
	c.next[row.Cohort]++
	c.sample[row.Name] = true
	c.failures = append(c.failures, row.Failures...)
	for key, count := range row.Counts {
		total := c.counts[key]
		total.add(count)
		c.counts[key] = total
	}
	return nil
}

func (c *readySampleCheckpoint) record(ctx context.Context, cohort int, name string, row readySampleReceipt, report *readyReport) error {
	row.Cohort, row.Name = cohort, name
	if err := json.NewEncoder(c.file).Encode(row); err != nil {
		return err
	}
	if err := c.apply(row); err != nil {
		return err
	}
	for key := range row.Counts {
		report.Counts[key] = c.counts[key]
	}
	if c.next[cohort]%256 == 0 {
		if err := c.file.Sync(); err != nil {
			return err
		}
	}
	return ctx.Err()
}
