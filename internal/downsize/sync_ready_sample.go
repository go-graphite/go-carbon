package downsize

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const (
	readyBaseSample = 100
	readyMinData    = 50
	readyMaxSample  = 2000 // additional candidates are bounded independently for each donor and read-back
	readyMaxReasons = 20
)

type readySampleFailure struct {
	Gate                    string    `json:"gate"`
	Window                  syncRange `json:"window"`
	Name                    string    `json:"name"`
	Missing                 int       `json:"missing_points"`
	ReferenceStep           int64     `json:"reference_step"`
	ObservedStep            int64     `json:"observed_step"`
	ExpectedStep            int64     `json:"expected_step,omitempty"`
	StepMismatch            int       `json:"step_mismatch"`
	ValueMismatch           int       `json:"value_mismatch"`
	FirstDifferingTimestamp int64     `json:"first_differing_timestamp"`
}

type readyCandidate struct {
	name string
	hash uint64
}

func readyNameRank(name string) readyCandidate {
	h := fnv.New64a()
	_, _ = io.WriteString(h, name)
	return readyCandidate{name, h.Sum64()}
}

func readyRankLess(a, b readyCandidate) bool {
	return a.hash < b.hash || a.hash == b.hash && a.name < b.name
}

// Keep the worst rank at the root so catalog size does not affect memory use.
type readyCandidates []readyCandidate

func (h readyCandidates) Len() int           { return len(h) }
func (h readyCandidates) Less(i, j int) bool { return readyRankLess(h[j], h[i]) }
func (h readyCandidates) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *readyCandidates) Push(x any)        { *h = append(*h, x.(readyCandidate)) }
func (h *readyCandidates) Pop() any {
	last := len(*h) - 1
	x := (*h)[last]
	*h = (*h)[:last]
	return x
}

func (h *readyCandidates) consider(c readyCandidate, limit int) {
	if len(*h) < limit {
		heap.Push(h, c)
	} else if readyRankLess(c, (*h)[0]) {
		(*h)[0] = c
		heap.Fix(h, 0)
	}
}

func (h readyCandidates) names() []string {
	sort.Slice(h, func(i, j int) bool { return readyRankLess(h[i], h[j]) })
	names := make([]string, len(h))
	for i, c := range h {
		names[i] = c.name
	}
	return names
}

type readySamplePlan struct {
	Key              string             `json:"key"`
	Now              int64              `json:"now"`
	Baseline         []string           `json:"baseline"`
	Target           []string           `json:"target"`
	Donors           []readyDonorSample `json:"donors"`
	PolicyNames      int                `json:"policy_names"`
	ExpectedAbsent   int                `json:"expected_absent"`
	PolicyMismatches int                `json:"policy_mismatches"`
	PolicyReasons    []string           `json:"policy_reasons,omitempty"`
}

type readyDonorSample struct {
	Names    []string                 `json:"names"`
	Baseline int                      `json:"baseline"`
	Archives map[string][]syncArchive `json:"archives"`
}

// Finish policy parity over the entire eligible catalog before testing the
// sample. Keep the prior 100-name cohorts as the starting sample for each
// store, including the union of those cohorts for donor parity.
func planReadySample(ctx context.Context, o syncOptions, r syncReadyOptions, b syncReadyBackend, state, key string, previous []string) (readySamplePlan, error) {
	plan := readySamplePlan{Key: key, Donors: make([]readyDonorSample, len(o.from))}
	scope := &syncer{o: o}
	if err := scope.initOwnership(); err != nil {
		return plan, err
	}
	f, scan, err := openLines(filepath.Join(state, "union.tsv"))
	if err != nil {
		return plan, err
	}
	defer f.Close()
	limit := readyBaseSample
	if r.scope != "windows" && len(r.recheck) == 0 {
		limit = readyMaxSample
	}
	donors := make([]readyCandidates, len(o.from))
	var target readyCandidates
	recheck := make(map[string]bool, len(r.recheck))
	for _, name := range r.recheck {
		recheck[name] = true
	}
	prior := make(map[string]bool, len(previous))
	for _, name := range previous {
		prior[name] = true
	}
	baseline := map[string]bool{}
	err = walkReadyPolicies(ctx, o, b, scan, func(name string, mask uint64) bool {
		return scope.ownsSyncName(name, mask) && (mask != 0 || o.namesFile != "") &&
			!o.issues.excluded(name) && (len(recheck) == 0 || recheck[name])
	}, func(batch readyPolicyBatch) {
		plan.ExpectedAbsent += len(batch.excluded)
		if len(batch.excluded) > 0 {
			event("sync_expected_absent", map[string]any{"phase": "ready policy", "names": len(batch.excluded), "reason": "target_expiration"})
		}
		for _, name := range batch.names {
			q, onTarget := batch.target[name]
			namedMissing := r.closeoutMissing[name]
			eligible := onTarget && !namedMissing && (o.includeShort || !readyShort(q.Archives))
			var rank readyCandidate
			if eligible {
				rank = readyNameRank(name)
				target.consider(rank, limit)
				if prior[name] {
					baseline[name] = true
				}
			}
			for i, source := range o.from {
				p, ok := batch.sources[i][name]
				if !ok || batch.excluded[name] || (!o.includeShort && readyShort(p.Archives)) {
					continue
				}
				if eligible {
					donors[i].consider(rank, limit)
				}
				if !onTarget && !namedMissing || onTarget && !readyPoliciesEqual(p, q) {
					plan.PolicyMismatches++
					if len(plan.PolicyReasons) < 1000 {
						plan.PolicyReasons = append(plan.PolicyReasons, fmt.Sprintf("policy mismatch %s %s (aggregation/retention/xFilesFactor)", source, name))
					}
				}
			}
		}
		plan.PolicyNames += len(batch.names)
		if plan.PolicyNames%10000 < len(batch.names) {
			event("sync_ready_progress", map[string]any{"phase": "ready policy", "names": plan.PolicyNames, "policy_mismatches": plan.PolicyMismatches})
		}
	})
	if err != nil {
		return plan, err
	}
	plan.Target = target.names()
	for _, name := range plan.Target[:min(readyBaseSample, len(plan.Target))] {
		baseline[name] = true
	}
	rankedDonors := make([][]string, len(donors))
	for i, ranked := range donors {
		rankedDonors[i] = ranked.names()
		for _, name := range rankedDonors[i][:min(readyBaseSample, len(ranked))] {
			baseline[name] = true
		}
	}
	plan.Baseline = readySortedSample(baseline)
	for i, source := range o.from {
		names := append([]string(nil), plan.Baseline...)
		for _, name := range rankedDonors[i] {
			if !baseline[name] {
				names = append(names, name)
			}
		}
		policies, err := b.Policies(ctx, source, names)
		if err != nil {
			return plan, err
		}
		donor := readyDonorSample{Archives: make(map[string][]syncArchive, len(policies))}
		for j, name := range names {
			p, ok := policies[name]
			if !ok || (!o.includeShort && readyShort(p.Archives)) {
				continue
			}
			donor.Names = append(donor.Names, name)
			donor.Archives[name] = p.Archives
			if j < len(plan.Baseline) {
				donor.Baseline++
			}
		}
		plan.Donors[i] = donor
	}
	plan.Now = o.now().Unix()
	return plan, nil
}

func readySortedSample(names map[string]bool) []string {
	ranks := make([]readyCandidate, 0, len(names))
	for name := range names {
		ranks = append(ranks, readyNameRank(name))
	}
	sort.Slice(ranks, func(i, j int) bool { return readyRankLess(ranks[i], ranks[j]) })
	out := make([]string, 0, len(ranks))
	for _, rank := range ranks {
		out = append(out, rank.name)
	}
	return out
}

func readyChecks(ctx context.Context, o syncOptions, r syncReadyOptions, b syncReadyBackend, state string, report *readyReport) error {
	if err := frontierReadyBounds(o, r, report); err != nil {
		return err
	}
	return readySampleChecks(ctx, o, r, b, state, report)
}

func readySampleChecks(ctx context.Context, o syncOptions, r syncReadyOptions, b syncReadyBackend, state string, report *readyReport) (err error) {
	// Restarts are closed only after their final observation second has elapsed.
	for _, w := range report.Restarts {
		if now := o.now().Unix(); now < w.Until {
			if err := sleepContext(ctx, time.Duration(w.Until-now)*time.Second); err != nil {
				return err
			}
		}
	}
	checkpoint, err := openReadySample(ctx, o, r, b, state, report)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, checkpoint.file.Sync(), checkpoint.file.Close())
	}()
	plan := checkpoint.plan
	report.PolicyNames, report.PolicyMismatches, report.ExpectedAbsent = plan.PolicyNames, plan.PolicyMismatches, plan.ExpectedAbsent
	report.Reasons = append(report.Reasons, plan.PolicyReasons...)
	if len(plan.Target) < readyBaseSample && len(r.recheck) == 0 {
		report.Reasons = append(report.Reasons, fmt.Sprintf("sample minimum: %d names; require %d", len(plan.Target), readyBaseSample))
	}
	defer func() {
		report.Sample = readySortedSample(checkpoint.sample)
		report.SampleFailures = checkpoint.failures
		for i, f := range checkpoint.failures {
			if i == readyMaxReasons {
				report.Reasons = append(report.Reasons, fmt.Sprintf("%d more sample failures in ready.json", len(checkpoint.failures)-i))
				break
			}
			report.Reasons = append(report.Reasons, fmt.Sprintf("%s window %q [%d,%d) name %q: missing=%d steps=%d/%d expected_step=%d step_mismatch=%d value_mismatch=%d first_timestamp=%d",
				f.Gate, f.Window.Name, f.Window.From, f.Window.Until, f.Name, f.Missing, f.ReferenceStep, f.ObservedStep, f.ExpectedStep, f.StepMismatch, f.ValueMismatch, f.FirstDifferingTimestamp))
		}
	}()
	for key, row := range checkpoint.counts {
		report.Counts[key] = row
	}
	minimum := len(r.recheck) == 0 && r.scope != "windows"
	for i, source := range o.from {
		donor := plan.Donors[i]
		history, period := "history "+source, "period "+source
		for j := checkpoint.next[i]; j < len(donor.Names); j++ {
			if j >= donor.Baseline && (!minimum || (checkpoint.counts[history].Names >= readyMinData && checkpoint.counts[period].Names >= readyMinData)) {
				break
			}
			name := donor.Names[j]
			row, err := readyDonorChecks(ctx, o, r, b, report.Windows, source, name, plan.Now, donor.Archives[name])
			if err != nil {
				return err
			}
			if err := checkpoint.record(ctx, i, name, row, report); err != nil {
				return err
			}
		}
		for _, key := range []string{period, history} {
			if row := checkpoint.counts[key]; minimum && row.Names < readyMinData {
				report.Reasons = append(report.Reasons, fmt.Sprintf("%s sample minimum: %d names with data; require %d (checked %d candidates)", key, row.Names, readyMinData, checkpoint.next[i]))
			}
		}
	}
	keys := make([]string, 0, len(report.Counts))
	for key := range report.Counts {
		if !strings.HasPrefix(key, "readback ") && report.Counts[key].failed() {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	for _, key := range keys {
		report.Reasons = append(report.Reasons, fmt.Sprintf("parity %s: %+v", key, report.Counts[key]))
	}
	until := plan.Now - 3600
	readWindows := syncRanges{{"86400", until - 86400, until}, {"604800", until - 7*86400, until}}
	if r.scope == "windows" {
		readWindows = report.Windows
	}
	readKeys := make([]string, len(readWindows))
	for i, w := range readWindows {
		readKeys[i] = "readback " + w.Name
		if r.scope == "windows" {
			readKeys[i] = fmt.Sprintf("readback window %d %s", i, w.Name)
		}
	}
	readIndex := len(o.from)
	for j := checkpoint.next[readIndex]; j < len(plan.Target); j++ {
		needData := false
		for _, key := range readKeys {
			needData = needData || (minimum && checkpoint.counts[key].Names < readyMinData)
		}
		if j >= readyBaseSample && !needData {
			break
		}
		name := plan.Target[j]
		row := newReadySampleReceipt()
		for i, w := range readWindows {
			count, failure, err := readyReadbackCompare(ctx, o, r, b, name, w)
			if err != nil {
				return fmt.Errorf("%s name %q: %w", readKeys[i], name, err)
			}
			row.add(readKeys[i], w, name, count, failure)
		}
		if err := checkpoint.record(ctx, readIndex, name, row, report); err != nil {
			return err
		}
	}
	for _, key := range readKeys {
		row := checkpoint.counts[key]
		report.Counts[key] = row
		if (minimum && row.Names < readyMinData) || row.failed() {
			report.Reasons = append(report.Reasons, fmt.Sprintf("%s minimum/parity failure: %+v (checked %d candidates)", key, row, checkpoint.next[readIndex]))
		}
	}
	return nil
}

func readyDonorChecks(ctx context.Context, o syncOptions, r syncReadyOptions, b syncBackend, windows syncRanges, source, name string, now int64, archives []syncArchive) (readySampleReceipt, error) {
	result := newReadySampleReceipt()
	if r.scope != "windows" {
		key := "history " + source
		for _, a := range archives {
			from, until := syncWindow(now, a, o.settle)
			if r.closeoutHorizon > 0 {
				until = min(until, r.closeoutHorizon/a.Step*a.Step)
			}
			if from >= until {
				continue
			}
			w := syncRange{"history", from, until}
			count, failure, err := readyCompareStores(ctx, b, source, o.to, name, w, a.Step)
			if err != nil {
				return result, fmt.Errorf("%s name %q: %w", key, name, err)
			}
			result.add(key, w, name, count, failure)
		}
		// A metric can contain data in several archives but counts as one name.
		history := result.Counts[key]
		history.Names = min(history.Names, 1)
		result.Counts[key] = history
	}
	for i, w := range append(append(syncRanges(nil), r.period...), windows...) {
		key := "period " + source
		if i >= len(r.period) {
			key = fmt.Sprintf("window %d %s %s", i, w.Name, source)
		}
		count, failure, err := readyCompareStores(ctx, b, source, o.to, name, w, 0)
		if err != nil {
			return result, fmt.Errorf("%s name %q: %w", key, name, err)
		}
		result.add(key, w, name, count, failure)
	}
	return result, nil
}

func readyCompareStores(ctx context.Context, b syncBackend, source, target, name string, w syncRange, step int64) (readyCount, readySampleFailure, error) {
	s, err := b.Fetch(ctx, source, []string{name}, w.From, w.Until)
	if err != nil {
		return readyCount{}, readySampleFailure{}, err
	}
	t, err := b.Fetch(ctx, target, []string{name}, w.From, w.Until)
	if err != nil {
		return readyCount{}, readySampleFailure{}, err
	}
	row, failure := readyCompareSeries(s[name], t[name], w, step, false)
	return row, failure, nil
}

func readyReadbackCompare(ctx context.Context, o syncOptions, r syncReadyOptions, b syncReadyBackend, name string, w syncRange) (readyCount, readySampleFailure, error) {
	target, err := b.Fetch(ctx, o.to, []string{name}, w.From, w.Until)
	if err != nil {
		return readyCount{}, readySampleFailure{}, err
	}
	t := target[name]
	hasData := false
	for i := range t.Values {
		if t.finite(t.Start + int64(i)*t.Step) {
			hasData = true
			break
		}
	}
	if !hasData {
		return readyCount{}, readySampleFailure{}, nil
	}
	api, err := b.Readback(ctx, r.carbonAPI, name, w.From, w.Until)
	if err != nil {
		return readyCount{}, readySampleFailure{}, err
	}
	// JSON renders with one datapoint have no explicit step. Confirm the
	// cadence with one earlier slot and keep the original timestamp and value
	// as the evidence used by the comparison.
	if api.Step == 0 && len(api.Values) == 1 && t.Step > 0 {
		wider, err := b.Readback(ctx, r.carbonAPI, name, w.From-t.Step, w.Until)
		if err != nil {
			return readyCount{}, readySampleFailure{}, err
		}
		if wider.Step == t.Step && wider.finite(api.Start) &&
			readyValueEqual(api.Values[0], wider.Values[(api.Start-wider.Start)/wider.Step]) {
			api.Step = wider.Step
		}
	}
	row, failure := readyCompareSeries(t, api, w, 0, true)
	return row, failure, nil
}

func readyCompareSeries(reference, observed syncSeries, w syncRange, expectedStep int64, readback bool) (row readyCount, failure readySampleFailure) {
	failure.ReferenceStep, failure.ObservedStep, failure.ExpectedStep = reference.Step, observed.Step, expectedStep
	stepsDiffer := reference.Step != observed.Step || (expectedStep > 0 && reference.Step != expectedStep)
	var firstPoint int64
	for i, value := range reference.Values {
		ts := reference.Start + int64(i)*reference.Step
		if (!readback && (ts < w.From || ts >= w.Until)) || !reference.finite(ts) {
			continue
		}
		missing := !observed.finite(ts)
		different := readback && !missing && !readyValueEqual(value, observed.Values[(ts-observed.Start)/observed.Step])
		if row.Points == 0 {
			firstPoint = ts
		}
		if row.Missing == 0 && row.ValueMismatch == 0 && (missing || different) {
			failure.FirstDifferingTimestamp = ts
		}
		row.Points++
		if missing {
			row.Missing++
		}
		if different {
			row.ValueMismatch++
		}
	}
	if row.Points != 0 {
		row.Names = 1
		if stepsDiffer {
			row.StepMismatch = 1
			if row.Missing == 0 && row.ValueMismatch == 0 {
				failure.FirstDifferingTimestamp = firstPoint
			}
		}
	}
	failure.Missing, failure.StepMismatch, failure.ValueMismatch = row.Missing, row.StepMismatch, row.ValueMismatch
	return row, failure
}

func (r readyCount) failed() bool {
	return r.Missing > 0 || r.StepMismatch > 0 || r.ValueMismatch > 0
}

func (r *readyCount) add(a readyCount) {
	r.Names += a.Names
	r.Points += a.Points
	r.Missing += a.Missing
	r.StepMismatch += a.StepMismatch
	r.ValueMismatch += a.ValueMismatch
}
