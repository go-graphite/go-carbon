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
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
)

// Stores hold tens of millions of names, so discovery never keeps a catalog
// in memory: every store's byte-sorted catalog is paged in the background and
// k-way merged straight into union.tsv (name, source mask, on target) and
// missing.tsv (names only sources hold). Verification streams union.tsv.

// syncNameSource yields names with their source masks in byte order; next
// returns io.EOF at the end.
type syncNameSource struct {
	id     func() int64 // stable union catalog line number for the last yielded name
	total  int
	next   func() (string, uint64, error)
	close  func()
	rewind func() // local catalog only; never relists a backend
}

func (s *syncer) unionPath() string   { return filepath.Join(s.o.state, "union.tsv") }
func (s *syncer) missingPath() string { return filepath.Join(s.o.state, "missing.tsv") }

type syncLister struct {
	pages       chan syncNamePage
	errc        chan error
	page        syncNamePage
	head        string
	headChanged bool // head may have changed since --changed-since (always true without it)
	done        bool
	finished    chan struct{}
}

func (s *syncer) startList(ctx context.Context, store, after string) *syncLister {
	if s.o.namesFile != "" {
		return s.startScopedList(ctx, store, after)
	}
	l := &syncLister{pages: make(chan syncNamePage, 4), errc: make(chan error, 1), finished: make(chan struct{})}
	go func() {
		defer close(l.pages)
		defer close(l.finished)
		// Each store merges its catalog with the same sorted file. Keep only
		// one name in memory, even for multi-million-name copy inventories.
		var scope *bufio.Scanner
		var wanted string
		advanceScope := func() {
			for scope.Scan() {
				wanted = strings.TrimSpace(scope.Text())
				if wanted != "" {
					return
				}
			}
			wanted = ""
		}
		if s.o.namesFile != "" {
			file, err := os.Open(s.o.namesFile)
			if err != nil {
				l.errc <- fmt.Errorf("--names: %w", err)
				return
			}
			defer file.Close()
			scope = bufio.NewScanner(file)
			scope.Buffer(make([]byte, 256<<10), 1<<20)
			advanceScope()
		}
		for {
			listed, err := s.listPage(ctx, store, after)
			if err != nil {
				l.errc <- fmt.Errorf("list %s: %w", store, err)
				return
			}
			page := listed.names
			if len(page) == 0 {
				return
			}
			for i, n := range page {
				if n <= after || (i > 0 && n <= page[i-1]) {
					l.errc <- fmt.Errorf("list %s: catalog not byte-sorted at %q", store, n)
					return
				}
			}
			after = page[len(page)-1]
			if scope != nil {
				var selected []string
				for _, n := range page {
					for wanted != "" && wanted < n {
						advanceScope()
					}
					if wanted == n {
						selected = append(selected, n)
					}
				}
				if err := scope.Err(); err != nil {
					l.errc <- fmt.Errorf("--names: %w", err)
					return
				}
				page, listed.changed = selected, nil
			}
			select {
			case l.pages <- syncNamePage{page, listed.changed}:
			case <-ctx.Done():
				return
			}
		}
	}()
	return l
}

func (l *syncLister) advance(ctx context.Context) error {
	for len(l.page.names) == 0 {
		var page syncNamePage
		var ok bool
		select {
		case page, ok = <-l.pages:
		case <-ctx.Done():
			return ctx.Err()
		}
		if !ok {
			select {
			case err := <-l.errc:
				return err
			default:
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			l.done = true
			return nil
		}
		l.page = page
	}
	l.head, l.headChanged = l.page.names[0], l.page.changed == nil || l.page.changed[0]
	l.page.names = l.page.names[1:]
	if l.page.changed != nil {
		l.page.changed = l.page.changed[1:]
	}
	return nil
}

type syncTSV struct {
	file *os.File
	w    *bufio.Writer
}

// discover durably merges consumed catalog prefixes. A journal checkpoint binds
// per-source cursors to exact offsets in both output files; recovery drops only
// the tail written after the last committed checkpoint.
func (s *syncer) discover(ctx context.Context) error {
	if rows := s.j.find(func(r syncRow) bool { return r.Kind == "discovered" }); len(rows) > 0 {
		r := rows[0]
		s.sum.Discovered, s.sum.Missing, s.sum.NotOwned, s.sum.OnTarget, s.both = r.Names, r.Missing, r.NotOwned, r.OnTarget, r.Both
		s.sum.Unchanged = r.Unchanged
		event("sync_discover_resumed", map[string]any{"names": r.Names, "missing": r.Missing, "unchanged_since": r.Unchanged})
		return nil
	}
	if s.phaseBeforeResume("discover", 0) {
		return errors.New("resume: completed discovery has no durable receipt; refusing backend replay")
	}
	s.phase("discover")
	if err := s.beginPhase("discover", 0, 0); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stores := append([]string{s.o.to}, s.o.from...)
	if s.o.namesFile != "" {
		stores = append(stores, "@names")
	}
	cp := syncDiscoveryCheckpoint{Cursors: map[string]string{}}
	if rows := s.j.find(func(r syncRow) bool { return r.Kind == "discover_checkpoint" }); len(rows) > 0 {
		cp = *rows[len(rows)-1].Discovery
		cp.Cursors = cloneCursors(cp.Cursors)
		event("sync_discovery_resumed", map[string]any{"names": cp.Names, "cursors": cp.Cursors})
	}
	union, err := openDurableTSV(s.unionPath(), cp.UnionBytes)
	if err != nil {
		return err
	}
	defer union.file.Close()
	missing, err := openDurableTSV(s.missingPath(), cp.MissingBytes)
	if err != nil {
		return err
	}
	defer missing.file.Close()
	names, nMissing, notOwned, onTarget, both := cp.Names, cp.Missing, cp.NotOwned, cp.OnTarget, cp.Both
	unchanged := cp.Unchanged
	s.prog.done.Store(int64(names + unchanged))
	checkpoint := func() error {
		u, err := union.durableOffset()
		if err != nil {
			return err
		}
		m, err := missing.durableOffset()
		if err != nil {
			return err
		}
		cp.UnionBytes, cp.MissingBytes = u, m
		cp.Names, cp.Missing, cp.NotOwned, cp.OnTarget, cp.Both = names, nMissing, notOwned, onTarget, both
		cp.Unchanged = unchanged
		saved := cp
		saved.Cursors = cloneCursors(cp.Cursors)
		return s.j.append(syncRow{Kind: "discover_checkpoint", Discovery: &saved})
	}
	// Commit newly-created directory entries before any cursor can reference them.
	if err := syncDirectory(s.o.state); err != nil {
		return err
	}
	listers := make([]*syncLister, len(stores))
	defer func() {
		cancel()
		for _, l := range listers {
			if l != nil {
				<-l.finished
			}
		}
	}()
	for i, store := range stores {
		if store == "@names" {
			listers[i] = s.startExplicitNames(ctx, cp.Cursors[store])
		} else {
			listers[i] = s.startList(ctx, store, cp.Cursors[store])
		}
	}
	for _, l := range listers {
		if err := l.advance(ctx); err != nil {
			return err
		}
	}
	lastCheckpoint, processed := time.Now(), 0
	fail := func(err error) error { return errors.Join(err, checkpoint()) }
	for {
		head, found := "", false
		for _, l := range listers {
			if !l.done && (!found || l.head < head) {
				head, found = l.head, true
			}
		}
		if !found {
			break
		}
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		if processed >= syncListPage || time.Since(lastCheckpoint) >= 3*time.Second {
			if err := checkpoint(); err != nil {
				return err
			}
			lastCheckpoint, processed = time.Now(), 0
		}
		var mask, changed uint64
		inTarget := false
		for i, l := range listers {
			if l.done || l.head != head {
				continue
			}
			if i == 0 {
				inTarget = true
			} else if i <= len(s.o.from) {
				mask |= 1 << uint(i-1)
				if l.headChanged {
					changed |= 1 << uint(i-1)
				}
			}
		}
		owned := s.owner == nil || mask != 0 && s.owner(head)
		switch {
		case !owned:
			notOwned++
		case s.o.changedSince > 0 && mask != 0 && changed == 0:
			// No donor wrote it since --changed-since: its window points are
			// what the earlier verified copy proved. Counted, never in scope.
			unchanged++
			s.prog.done.Add(1)
		default:
			names++
			s.prog.done.Add(1)
			t := 0
			if inTarget {
				t = 1
				onTarget++
				if mask != 0 {
					both++
				}
			} else {
				nMissing++
				fmt.Fprintf(missing.w, "%s\t%x\n", head, mask)
			}
			fmt.Fprintf(union.w, "%s\t%x\t%d\n", head, mask, t)
		}
		processed++
		for i, l := range listers {
			if !l.done && l.head == head {
				cp.Cursors[stores[i]] = head
			}
		}
		// All cursors and both output rows now describe the same consumed prefix.
		for _, l := range listers {
			if !l.done && l.head == head {
				if err := l.advance(ctx); err != nil {
					return fail(err)
				}
			}
		}
	}
	if err := checkpoint(); err != nil {
		return err
	}
	s.sum.Discovered, s.sum.Missing, s.sum.NotOwned, s.sum.OnTarget, s.both = names, nMissing, notOwned, onTarget, both
	s.sum.Unchanged = unchanged
	if err := s.j.append(syncRow{Kind: "discovered", Names: names, Missing: nMissing, NotOwned: notOwned, OnTarget: onTarget, Both: both, Unchanged: unchanged}); err != nil {
		return err
	}
	fields := map[string]any{"names": names, "on_target": onTarget, "on_target_and_source": both, "missing": nMissing, "not_owned": notOwned}
	if s.o.changedSince > 0 {
		fields["changed_since"], fields["unchanged_since"] = s.o.changedSince, unchanged
	}
	event("sync_discovered", fields)
	return s.endPhase("discover", names)
}

func parseUnionLine(line string) (name string, mask uint64, onTarget bool, err error) {
	parts := strings.Split(line, "\t")
	if len(parts) < 2 {
		return "", 0, false, fmt.Errorf("bad state line %q", line)
	}
	mask, err = strconv.ParseUint(parts[1], 16, 64)
	return parts[0], mask, len(parts) > 2 && parts[2] == "1", err
}

func openLines(path string) (*os.File, *bufio.Scanner, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 256<<10), 1<<20)
	return f, scanner, nil
}

// verifyScopeNames is the size of the round-1 verification scope.
func (s *syncer) verifyScopeNames() int {
	if s.adoptingLegacyRound() {
		return s.sum.Discovered
	}
	if s.legacyCopyReceipts {
		return s.both + len(s.copied)
	}
	return s.sum.Discovered - s.targetOnlySkipped()
}

// targetOnlySkipped counts names only the target held at discovery. With
// sourceScope they are not verified: no source has points to give them.
func (s *syncer) targetOnlySkipped() int {
	if !s.o.sourceScope || s.legacyCopyReceipts {
		return 0
	}
	return s.sum.OnTarget - s.both
}

// unionSource streams the names to verify in round 1: every discovered name,
// or with sourceScope only names held by at least one source. Ordinals count
// skipped lines too, so ids stay stable catalog line numbers.
func (s *syncer) unionSource() syncNameSource {
	// Old entered rounds included target-only names. A newer READY-off
	// default must not shrink their input or invalidate their batch cursors.
	legacyRound := s.adoptingLegacyRound()
	ordinal := int64(-1)
	var f *os.File
	var scanner *bufio.Scanner
	return syncNameSource{
		id:    func() int64 { return ordinal },
		total: s.verifyScopeNames(),
		next: func() (string, uint64, error) {
			if f == nil {
				var err error
				if f, scanner, err = openLines(s.unionPath()); err != nil {
					return "", 0, err
				}
			}
			for scanner.Scan() {
				name, mask, onTarget, err := parseUnionLine(scanner.Text())
				if err != nil {
					return "", 0, err
				}
				ordinal++
				if s.legacyCopyReceipts && (mask == 0 || (!onTarget && !s.copied[name])) {
					continue
				}
				if s.o.sourceScope && !legacyRound && mask == 0 && onTarget {
					continue
				}
				return name, mask, nil
			}
			if err := scanner.Err(); err != nil {
				return "", 0, err
			}
			return "", 0, io.EOF
		},
		close: func() {
			if f != nil {
				_ = f.Close()
			}
		},
		rewind: func() {
			if f != nil {
				_ = f.Close()
			}
			f, scanner, ordinal = nil, nil, -1
		},
	}
}

// setSource yields a small re-verify set with masks read back from union.tsv.
func (s *syncer) setSource(set []string) (syncNameSource, error) {
	want := make(map[string]bool, len(set))
	for _, n := range set {
		want[n] = true
	}
	f, scanner, err := openLines(s.unionPath())
	if err != nil {
		return syncNameSource{}, err
	}
	defer f.Close()
	type entry struct {
		id   int64
		name string
		mask uint64
	}
	var picked []entry
	ordinal := int64(-1)
	for scanner.Scan() && len(picked) < len(want) {
		ordinal++
		name, mask, _, err := parseUnionLine(scanner.Text())
		if err != nil {
			return syncNameSource{}, err
		}
		if want[name] {
			picked = append(picked, entry{ordinal, name, mask})
		}
	}
	if err := scanner.Err(); err != nil {
		return syncNameSource{}, err
	}
	if len(picked) != len(want) {
		return syncNameSource{}, fmt.Errorf("verification frontier contains %d names absent from catalog", len(want)-len(picked))
	}
	i := 0
	return syncNameSource{id: func() int64 { return picked[i-1].id }, total: len(picked), next: func() (string, uint64, error) {
		if i >= len(picked) {
			return "", 0, io.EOF
		}
		i++
		return picked[i-1].name, picked[i-1].mask, nil
	}, close: func() {}, rewind: func() { i = 0 }}, nil
}

type syncMissing struct {
	name string
	mask uint64
}

func (s *syncer) readMissing() ([]syncMissing, error) {
	f, scanner, err := openLines(s.missingPath())
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []syncMissing
	for scanner.Scan() {
		name, mask, _, err := parseUnionLine(scanner.Text())
		if err != nil {
			return nil, err
		}
		skip, e := s.excludePolicy(name, "missing")
		if e != nil {
			return nil, e
		}
		if skip {
			continue
		}
		out = append(out, syncMissing{name, mask})
	}
	return out, scanner.Err()
}

func syncShort(archives []syncArchive) bool {
	if len(archives) == 0 {
		return false
	}
	for _, a := range archives {
		if a.Step*a.Points > syncShortRetention {
			return false
		}
	}
	return true
}

// firstSource is the first holder in --from order that is not forbidden, or
// -1.
func firstSource(mask uint64, forbid map[string]bool, from []string) int {
	for i := range from {
		if mask&(1<<uint(i)) != 0 && !forbid[from[i]] {
			return i
		}
	}
	return -1
}

// dropShort checks bounded parallel batches and journals each completed batch.
// Missing source metadata is distinct from short retention, so another source
// can still supply a name that disappeared since discovery.
func (s *syncer) dropShort(ctx context.Context, src int, names []string) (keep, short, absent []string, err error) {
	// Exact names make the cache independent of batch size and wave boundaries.
	// Older receipts can be recovered when their bounds still account exactly
	// for the input names; never infer coverage from an ambiguous range.
	cached := map[string]byte{}
	for _, r := range s.j.find(func(r syncRow) bool { return r.Kind == "prechecked" && r.Source == s.o.from[src] }) {
		if len(names) == 0 || r.Last < names[0] || r.First > names[len(names)-1] {
			continue
		}
		selected := r.Selected
		if len(selected) > 0 {
			first := sort.SearchStrings(selected, names[0])
			last := sort.Search(len(selected), func(i int) bool { return selected[i] > names[len(names)-1] })
			selected = selected[first:last]
		} else {
			first := sort.SearchStrings(names, r.First)
			last := sort.Search(len(names), func(i int) bool { return names[i] > r.Last })
			if last-first != r.Names {
				continue
			}
			selected = names[first:last]
		}
		for _, n := range selected {
			cached[n] = 1
		}
		for _, n := range r.Short {
			cached[n] = 2
		}
		for _, n := range r.Absent {
			cached[n] = 3
		}
	}
	count := (len(names) + s.o.batch - 1) / s.o.batch
	rows := make([]syncRow, count)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan int)
	var wg sync.WaitGroup
	var once sync.Once
	var firstErr error
	fail := func(e error) { once.Do(func() { firstErr = e; cancel() }) }
	for worker := 0; worker < min(s.o.streams, count); worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				chunk := names[i*s.o.batch : min((i+1)*s.o.batch, len(names))]
				var unknown, valid []string
				r := syncRow{Kind: "prechecked", Source: s.o.from[src]}
				for _, n := range chunk {
					switch cached[n] {
					case 2:
						r.Short = append(r.Short, n)
					case 3:
						r.Absent = append(r.Absent, n)
					case 0:
						unknown = append(unknown, n)
						// Invalid names are left for the copier to reject locally.
						if chunkstore.ValidateMetricName(n) == nil {
							valid = append(valid, n)
						}
					}
				}
				if len(unknown) == 0 {
					rows[i] = r
					continue
				}
				info := map[string][]syncArchive{}
				var e error
				if len(valid) > 0 {
					info, e = s.b.Info(ctx, s.o.from[src], valid)
				}
				if e != nil {
					fail(e)
					return
				}
				fresh := syncRow{Kind: "prechecked", Source: s.o.from[src], First: unknown[0], Last: unknown[len(unknown)-1], Names: len(unknown), Selected: unknown}
				for _, n := range unknown {
					if chunkstore.ValidateMetricName(n) != nil {
						continue
					} else if _, ok := info[n]; !ok {
						fresh.Absent = append(fresh.Absent, n)
					} else if !s.o.includeShort && syncShort(info[n]) {
						fresh.Short = append(fresh.Short, n)
					}
				}
				if e := s.j.append(fresh); e != nil {
					fail(e)
					return
				}
				r.Short = append(r.Short, fresh.Short...)
				r.Absent = append(r.Absent, fresh.Absent...)
				rows[i] = r
			}
		}()
	}
	// The workers touch only their rows, the journal (which locks itself) and
	// the donor, so overlapping waves may precheck while another one copies.
	s.ioUnlocked(func() {
	feed:
		for i := range rows {
			select {
			case jobs <- i:
			case <-ctx.Done():
				break feed
			}
		}
		close(jobs)
		wg.Wait()
	})
	if firstErr != nil {
		return nil, nil, nil, firstErr
	}
	if ctx.Err() != nil {
		return nil, nil, nil, ctx.Err()
	}
	for i, r := range rows {
		skip := map[string]bool{}
		for _, n := range r.Short {
			skip[n] = true
			short = append(short, n)
		}
		for _, n := range r.Absent {
			skip[n] = true
			absent = append(absent, n)
		}
		for _, n := range names[i*s.o.batch : min((i+1)*s.o.batch, len(names))] {
			if !skip[n] {
				keep = append(keep, n)
			}
		}
	}
	return keep, short, absent, nil
}

// recoverMissingWaves adopts pre-wave-manifest journals from older clients.
// Authenticate each original prechecked name set before adopting its receipts.
// Older clients could overwrite the sibling input when reusing a wave number.
func (s *syncer) recoverMissingWaves(src int, missing []syncMissing) error {
	paths, err := filepath.Glob(filepath.Join(s.o.state, fmt.Sprintf("missing-batch-r*-s%d*.jsonl", src)))
	if err != nil {
		return err
	}
	rows := s.j.find(func(r syncRow) bool { return r.Source == s.o.from[src] })
	// One pass over the rows: a campaign has thousands of wave journals and
	// hundreds of thousands of rows, and a scan per journal copies every row.
	represented := map[int]bool{}
	for i := range rows {
		if rows[i].Kind == "missing-wave" {
			represented[rows[i].Round] = true
		}
	}
	for _, path := range paths {
		var group, source int
		if _, err := fmt.Sscanf(filepath.Base(path), "missing-batch-r%d-s%d", &group, &source); err != nil || source != src {
			continue
		}
		if represented[group] {
			continue
		}
		namesPath := strings.TrimSuffix(path, ".jsonl") + ".names"
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		var header copyRow
		err = json.NewDecoder(file).Decode(&header)
		file.Close()
		if err != nil {
			return fmt.Errorf("read legacy copy header: %w", err)
		}
		names, err := s.legacyWaveNames(header, namesPath, src, group, rows, missing)
		if err != nil {
			return fmt.Errorf("legacy missing-copy journal %s: %w", path, err)
		}
		if len(names) == 0 {
			continue
		}
		// Completed old waves already have parent receipts. Restore their exact
		// membership even when vanished names make bound-only replay ambiguous.
		complete := false
		for _, r := range rows {
			if r.Kind == "copied" && r.Phase == "missing-batch" && r.Round == group && r.Names == len(names) && r.First == names[0] && r.Last == names[len(names)-1] {
				complete = len(r.Failed) == 0
				// An ordinary receipt may already have been replayed above.
				unseen := false
				for _, n := range names {
					unseen = unseen || (!s.copied[n] && !s.failedCp[n])
				}
				if unseen {
					s.restoreMissingCopy(names, r)
				}
				break
			}
		}
		if complete {
			continue
		}
		if err := s.j.append(syncRow{Kind: "missing-wave", Source: s.o.from[src], Round: group, Selected: names, SelectionComplete: true}); err != nil {
			return err
		}
	}
	return nil
}

func (s *syncer) copyMissing(ctx context.Context) error {
	// Older window campaigns recorded full-history imports with the same
	// per-source receipts as non-window campaigns. Replay that protocol for
	// their lifetime so switching transports cannot repeat completed imports.
	legacy := len(s.j.find(func(r syncRow) bool {
		return r.Kind == "copied" && (r.Phase == "missing" || r.Phase == "missing-batch")
	})) > 0
	s.legacyCopyReceipts = s.windowOnly() && legacy
	if s.windowOnly() && !legacy {
		return s.copyMissingWindow(ctx)
	}
	missing, err := s.readMissing()
	if err != nil {
		return err
	}
	if len(s.copied) == 0 {
		// Growing a map of tens of millions of names rehashes it repeatedly.
		s.copied = make(map[string]bool, s.j.copyReceiptNames())
	}
	done := map[string]syncRow{}
	for _, r := range s.j.find(func(r syncRow) bool { return r.Kind == "copied" && !r.Forbidden && r.Phase == "missing" }) {
		done[r.Source] = r
	}
	s.phase("copy")
	if err := s.beginPhase("copy", 0, len(missing)); err != nil {
		return err
	}
	if !s.legacyCopyReceipts {
		s.prog.planVerification(int64(s.verifyScopeNames()))
	}
	short := map[string]bool{}
	work := 0
	for src, source := range s.o.from {
		replayBase := s.prog.done.Load()
		var names []string
		for _, m := range missing {
			// The source test is a few bit operations; test it before three
			// lookups in maps that hold every copied name of a large campaign.
			if firstSource(m.mask, s.forbid, s.o.from) == src && !s.copied[m.name] && !short[m.name] && !s.failedCp[m.name] {
				names = append(names, m.name)
			}
		}
		if r, ok := done[source]; ok {
			for _, n := range r.Short {
				short[n] = true
			}
			s.applyCopy(names, r.Short, r.Copied, r.Failed, r.Forbidden)
			s.prog.advance(int64(len(s.copied) + len(short) + len(s.failedCp)))
			s.prog.replayed.Add(s.prog.done.Load() - replayBase)
			continue
		}
		if len(names) == 0 {
			continue
		}
		// Batch widths depend on the stream budget, which may change on resume.
		// Recover old receipts by their sorted name bounds before making new waves.
		for _, r := range s.j.find(func(r syncRow) bool {
			return r.Kind == "copied" && !r.Forbidden && r.Phase == "missing-batch" && r.Source == source
		}) {
			first := sort.SearchStrings(names, r.First)
			last := sort.Search(len(names), func(i int) bool { return names[i] > r.Last })
			if first >= last {
				continue
			}
			batch := names[first:last]
			shortNames := map[string]bool{}
			for _, n := range r.Short {
				shortNames[n] = true
			}
			count := 0
			for _, n := range batch {
				if !shortNames[n] {
					count++
				}
			}
			// A precheck may have omitted absent names inside the bounds. Do not
			// credit an ambiguous range without an exact accounting of its names.
			if len(r.Selected) > 0 {
				batch = r.Selected
			} else if count != r.Names {
				continue
			}
			for _, n := range r.Short {
				short[n] = true
			}
			s.restoreMissingCopy(batch, r)
		}
		if err := s.recoverMissingWaves(src, missing); err != nil {
			return err
		}
		absentSource := map[string]bool{}
		// Keep a pending wave's exact input stable across retries and changes to
		// concurrency. Its precheck rows and transfer journal remain reusable.
		pending := s.j.find(func(r syncRow) bool { return r.Kind == "missing-wave" && r.Source == source })
		reserved := reserveMissingWaves(names, pending)
		nextGroup := 1
		for _, r := range s.j.find(func(r syncRow) bool { return r.Kind == "copied" && r.Source == source }) {
			nextGroup = max(nextGroup, r.Round+1)
		}
		for _, r := range pending {
			nextGroup = max(nextGroup, r.Round+1)
		}
		wave := s.o.batch * s.o.streams
		if sized, ok := s.b.(interface{ copyWaveNames(string, int) int }); ok {
			wave = sized.copyWaveNames(source, s.o.batch)
		}
		var fresh []string
		for i, n := range names {
			if reserved[i/64]&(uint64(1)<<uint(i%64)) == 0 && !s.copied[n] && !short[n] && !s.failedCp[n] {
				fresh = append(fresh, n)
			}
		}
		depth := 1
		if p, ok := s.b.(interface{ copyPipelineDepth(string) int }); ok {
			depth = max(1, p.copyPipelineDepth(source))
		}
		pipe := s.startWavePipe(ctx, depth)
		process := func(ctx context.Context, chunk []string, group int, prepared bool) error {
			unfinished := false
			for _, n := range chunk {
				unfinished = unfinished || (!s.copied[n] && !short[n] && !s.failedCp[n] && !s.o.issues.excluded(n))
			}
			if !unfinished {
				return nil
			}
			checkedAt := time.Now()
			keep := chunk
			var shortNames, absent []string
			var err error
			if !prepared {
				keep, shortNames, absent, err = s.dropShort(ctx, src, chunk)
			}
			if err != nil {
				return err
			}
			for _, n := range shortNames {
				short[n] = true
			}
			for _, n := range absent {
				absentSource[n] = true
			}
			event("sync_prechecked", map[string]any{"source": source, "names": len(chunk), "keep": len(keep), "short": len(shortNames), "absent": len(absent), "group": group, "seconds": time.Since(checkedAt).Seconds(), "names_per_second": float64(len(chunk)) / time.Since(checkedAt).Seconds()})
			allDone := true
			for _, n := range keep {
				allDone = allDone && (s.copied[n] || s.failedCp[n] || s.o.issues.excluded(n))
			}
			completed := int64(len(s.copied) + len(short) + len(s.failedCp))
			s.prog.advance(completed)
			// A previous completed attempt may contain successful names alongside
			// failures. Its journal reports those names too: count them only once.
			base := completed
			for _, n := range keep {
				if s.copied[n] || s.failedCp[n] {
					base--
				}
			}
			if allDone {
				return nil
			}
			res := syncCopyResult{}
			if len(keep) > 0 {
				copyCtx := context.WithValue(ctx, syncCopyDurableProgressKey{}, func(done int64, replay bool) {
					old := s.prog.done.Load()
					s.prog.advance(base + done)
					if replay {
						s.prog.replayed.Add(s.prog.done.Load() - old)
					}
				})
				if res, err = s.copyFrom(copyCtx, "missing-batch", group, src, keep, shortNames...); err != nil {
					return err
				}
			}
			s.applyCopy(keep, nil, res.Copied, res.Failed, res.Forbidden)
			work += len(chunk)
			s.prog.advance(int64(len(s.copied) + len(short) + len(s.failedCp)))
			return nil
		}
		// Restore durable progress before doing any new metadata or transfer I/O.
		s.prog.advance(int64(len(s.copied) + len(short) + len(s.failedCp)))
		s.prog.replayed.Add(s.prog.done.Load() - replayBase)
		for _, r := range pending {
			if !pipe.run(func(ctx context.Context) error { return process(ctx, r.Selected, r.Round, r.SelectionComplete) }) || s.forbid[source] {
				break
			}
		}
		for start := 0; start < len(fresh) && !s.forbid[source] && !pipe.failed(); start += wave {
			chunk, group := fresh[start:min(start+wave, len(fresh))], nextGroup
			if err := s.j.append(syncRow{Kind: "missing-wave", Source: source, Round: group, Selected: chunk}); err != nil {
				return errors.Join(err, pipe.wait())
			}
			if !pipe.run(func(ctx context.Context) error { return process(ctx, chunk, group, false) }) {
				break
			}
			nextGroup++
		}
		if err := pipe.wait(); err != nil {
			return err
		}
		for i := range missing {
			if absentSource[missing[i].name] {
				missing[i].mask &^= 1 << uint(src)
			}
		}
	}
	s.sum.Short = len(short)
	for _, m := range missing {
		if !s.copied[m.name] && !short[m.name] && !s.failedCp[m.name] && firstSource(m.mask, s.forbid, s.o.from) < 0 {
			reason := "missing_only_on_forbidden_source"
			if m.mask == 0 {
				continue // Fresh all-source verification resolves stale catalogs below.
			}
			s.addResidual(syncHole{Name: m.name, Source: s.sourcesOf(m.mask)}, reason)
		}
	}
	return s.endPhase("copy", work)
}

// Failed names remain eligible on resume; only successful receipts suppress
// work. The original wave and child journal keep the successful subset stable.
func (s *syncer) restoreMissingCopy(names []string, r syncRow) {
	failed := make(map[string]bool, len(r.Failed))
	for _, n := range r.Failed {
		failed[n] = true
	}
	successful := make([]string, 0, len(names))
	for _, n := range names {
		if !failed[n] {
			successful = append(successful, n)
		}
	}
	s.applyCopy(successful, r.Short, r.Copied, nil, r.Forbidden)
}

func (s *syncer) applyCopy(names, short []string, copied int, failed []string, forbidden bool) {
	if forbidden {
		return
	}
	skip := map[string]bool{}
	for _, n := range short {
		skip[n] = true
	}
	for _, n := range failed {
		skip[n] = true
		s.failedCp[n] = true
		s.addResidual(syncHole{Name: n}, "copy_failed")
	}
	newlyCopied := 0
	for _, n := range names {
		if !skip[n] && !s.copied[n] && !s.o.issues.excluded(n) {
			s.copied[n] = true
			newlyCopied++
		}
	}
	s.sum.Copied += min(copied, newlyCopied)
	s.sum.CopyFailed += len(failed)
}

// sortedKeys is a helper for deterministic output.
func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Explicit scope names are discovery candidates even when every catalog omits
// them. Their synthetic cursor carries no source bit and makes absence durable.
func (s *syncer) startExplicitNames(ctx context.Context, after string) *syncLister {
	l := &syncLister{pages: make(chan syncNamePage, 4), errc: make(chan error, 1), finished: make(chan struct{})}
	go func() {
		defer close(l.pages)
		defer close(l.finished)
		f, scan, err := openLines(s.o.namesFile)
		if err != nil {
			l.errc <- err
			return
		}
		defer f.Close()
		var page []string
		send := func() bool {
			select {
			case l.pages <- syncNamePage{names: page}:
				page = nil
				return true
			case <-ctx.Done():
				return false
			}
		}
		for scan.Scan() {
			n := strings.TrimSpace(scan.Text())
			if n <= after || !strings.HasPrefix(n, s.o.prefix) {
				continue
			}
			page = append(page, n)
			if len(page) == syncListPage && !send() {
				return
			}
		}
		if err := scan.Err(); err != nil {
			l.errc <- err
			return
		}
		if len(page) > 0 {
			send()
		}
	}()
	return l
}

// Explicit inventories use bounded metadata existence probes rather than walking
// an unrelated multi-million-name catalog. The synthetic lister retains names
// absent from every probe, so absence still requires the verifier's full proof.
func (s *syncer) startScopedList(ctx context.Context, store, after string) *syncLister {
	l := &syncLister{pages: make(chan syncNamePage, 4), errc: make(chan error, 1), finished: make(chan struct{})}
	go func() {
		defer close(l.pages)
		defer close(l.finished)
		// An empty destination has nothing to compare. Its authoritative native
		// catalogue avoids per-name metadata (or history) probes before the bulk
		// copy. Do not cache this result across discovery/restarts: imports may
		// have populated the target since an earlier attempt.
		if probe, ok := s.b.(interface {
			EmptyTarget(context.Context, string) (bool, error)
		}); ok && store == s.o.to {
			empty, err := probe.EmptyTarget(ctx, store)
			if err != nil {
				l.errc <- fmt.Errorf("list empty target %s: %w", store, err)
				return
			}
			if empty {
				return
			}
		}
		f, scan, err := openLines(s.o.namesFile)
		if err != nil {
			l.errc <- err
			return
		}
		defer f.Close()
		// Each store gets a bounded share of the stream budget. A cohort keeps
		// memory bounded and is emitted in input order despite concurrent reads.
		parallel := max(1, min(4, s.o.streams/(len(s.o.from)+1)))
		var batch []string
		flush := func() bool {
			if len(batch) == 0 {
				return true
			}
			pages := make([][]string, (len(batch)+499)/500)
			errs := make([]error, len(pages))
			var wg sync.WaitGroup
			for i := range pages {
				names := batch[i*500 : min(len(batch), (i+1)*500)]
				wg.Go(func() {
					// Discovery needs authoritative membership, not point equality.
					present, err := s.b.Info(ctx, store, names)
					errs[i] = err
					for _, n := range names {
						if _, found := present[n]; found {
							pages[i] = append(pages[i], n)
						}
					}
				})
			}
			wg.Wait()
			if err := errors.Join(errs...); err != nil {
				l.errc <- err
				return false
			}
			batch = nil
			for _, page := range pages {
				select {
				case l.pages <- syncNamePage{names: page}:
				case <-ctx.Done():
					return false
				}
			}
			return true
		}
		for scan.Scan() {
			n := strings.TrimSpace(scan.Text())
			if n > after && strings.HasPrefix(n, s.o.prefix) {
				batch = append(batch, n)
				if len(batch) >= 500*parallel && !flush() {
					return
				}
			}
		}
		if err := scan.Err(); err != nil {
			l.errc <- err
			return
		}
		flush()
	}()
	return l
}
