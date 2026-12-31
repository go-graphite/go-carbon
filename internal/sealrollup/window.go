package sealrollup

import (
	"cmp"
	"maps"
	"math"
	"slices"
	"sort"
)

// Version is one stored record version of one name. Raw versions come from
// seals: a point at the archive its batch's admission clock routes it to,
// aligned to that archive's step. Mat versions are window values written down
// by a merge (or a closed window the seal materialized): Order is the write
// order the value competes for its physical slot with, Upto the newest event
// order of its window the value already accounts for. A Ghost is a point whose
// physical slot a later point of the same batch (another epoch) took: never a
// value, but Whisper still propagated its window in that batch, so it is an
// event there. None is a materialized absence: as of Upto the window had no
// value; it only bounds the event walk and never competes for a slot.
type Version struct {
	Archive          int
	Time             int64
	Bits             uint64
	Order, Upto      uint64
	Seq              uint64 // descriptor precedence; transient, never encoded
	Class            uint8
	Mat, Ghost, None bool
}

func (r Version) newer(b Version) bool {
	if r.Time == b.Time && (r.Class != b.Class || r.Seq != b.Seq) {
		return r.Class > b.Class || r.Class == b.Class && r.Seq > b.Seq
	}
	return newer(r.Order, !r.Mat, r.Time, b.Order, !b.Mat, b.Time)
}

// Versions evaluates Whisper archives as a pure function of stored versions.
// A coarse window is the value of its newest successful Whisper event (a
// propagation or a direct write), its finer slots resolved as of that event.
// Build one per read over the versions the pinned generation holds for the
// name's ranges; it memoizes by (level, window or slot, as-of order).
type Versions struct {
	timeFirst bool
	c         Config
	recs      []Version
	orders    []uint64                // distinct stored orders, ascending
	slots     []map[int64]versionSlot // level -> physical slot
	events    []map[int64][]int       // level -> window start -> raw-version indices below the level, one per order
	absent    map[[2]int64]uint64     // (level, window) -> newest absence marker
	passes    map[uint64][]Version    // order -> raw versions (and ghosts) its pass wrote
	memoC     map[[2]uint64]bool      // (order, level) -> the pass wrote at that level
	memoV     map[[3]int64]slotValue  // (level, window, asOf)
	memoS     map[[3]int64]slotValue  // (level, slot, asOf)
	stats     struct{ walks, deepWalks int }
}

// Most slots hold one stored version and one window epoch. Keep those
// inline and allocate overflow only for another version or epoch.
type versionSlot struct {
	window int64
	record int // index into recs plus one, or zero when no version is stored
	more   *versionSlotOverflow
}

type versionSlotOverflow struct {
	records []int
	windows map[int64]struct{}
}

func (s versionSlot) recordIndices(yield func(int) bool) {
	if s.record != 0 && yield(s.record-1) && s.more != nil {
		for _, i := range s.more.records {
			if !yield(i) {
				return
			}
		}
	}
}

// windows visits the window starts with events or versions. The caller has
// already found this entry in the slot map.
func (s versionSlot) windows(yield func(int64) bool) {
	if yield(s.window) && s.more != nil {
		for w := range s.more.windows {
			if !yield(w) {
				return
			}
		}
	}
}

type slotValue struct {
	s      Sample // Sequence is the write order
	stored bool
	ok     bool
	seq    uint64
	class  uint8
}

// NewVersions indexes recs. It keeps recs; the caller must not modify them.
func NewVersions(c Config, recs []Version, timeFirst ...bool) *Versions {
	v := &Versions{c: c, recs: recs}
	if len(timeFirst) > 0 {
		v.timeFirst = timeFirst[0]
	}
	v.index()
	return v
}

// SlotValue is the content of physical slot s at coarse level a after every
// stored version: the newest of its stored versions and of the computed values
// of the windows that map to it.
func (f *Versions) SlotValue(a int, s int64) (Sample, bool) {
	v := f.slotAt(a, s, math.MaxUint64)
	return v.s, v.ok
}

// WindowRanges visits the physical slot ranges [first, last) whose versions
// window w of level a reads: its own slot, and at every finer level the slots
// covering [w, w+step) (two ranges where the ring wraps; the whole ring where
// the window spans it).
func WindowRanges(c Config, a int, w int64, visit func(level int, first, last int64) error) error {
	s := slot(w, c.Archives[a])
	if err := visit(a, s, s+1); err != nil {
		return err
	}
	for l := a - 1; l >= 0; l-- {
		al := c.Archives[l]
		n := c.Archives[a].Step / al.Step
		if n >= al.Count {
			if err := visit(l, 0, al.Count); err != nil {
				return err
			}
			continue
		}
		first := slot(w, al)
		if err := visit(l, first, min(first+n, al.Count)); err != nil {
			return err
		}
		if first+n > al.Count {
			if err := visit(l, 0, first+n-al.Count); err != nil {
				return err
			}
		}
	}
	return nil
}

// Version maps a stored record to the version the event walk reads. A Raw or
// Ghost record's order becomes the tick (batch order, target archive), its
// target archive being its own, so parts store no extra order bits. A Mat or
// None record competes at its batch order's tick below its archive and bounds
// the walk at its Upto. Upto 0 marks the seal's fallback window: the weakest
// version (order 1), it bounds no event walk and is a slot's value only where
// the stored versions yield no event at all. The seal's closed windows carry
// its known divergences from Whisper; with any stronger order they leak into
// the open windows.
func (r Record) Version() Version {
	v := Version{Archive: r.Archive, Time: r.Sample.Time, Bits: r.Sample.Bits}
	if r.Kind == KindRaw || r.Kind == KindGhost {
		v.Order = Tick(r.Order, r.Archive)
		v.Upto, v.Ghost = v.Order, r.Kind == KindGhost
		return v
	}
	v.Order, v.Upto = Tick(r.Order, max(r.Archive-1, 0)), r.Upto
	if r.Upto == 0 {
		v.Order = 1
	}
	v.Mat, v.None = r.Kind == KindMat, r.Kind == KindNone
	return v
}

// Record is the stored form of a window WriteDown materialized: Version maps
// it back to v. A Mat's order is the tick of the event (or stored version) its
// value came from; the stored batch order keeps that tick's batch, and the
// archive below the Mat's own stands for the sub-step (see Version).
func (v Version) Record(c Config) Record {
	r := Record{Delta: Delta{Archive: v.Archive, Slot: slot(v.Time, c.Archives[v.Archive]), Order: max(v.Order>>4, 1), Sample: Sample{Time: v.Time, Bits: v.Bits}}, Upto: v.Upto}
	r.Sample.Sequence = r.Order
	switch {
	case v.None:
		r.Kind, r.Sample.Bits = KindNone, 0
	case v.Mat:
		r.Kind = KindMat
	case v.Ghost:
		r.Kind, r.Upto = KindGhost, 0
	default:
		r.Upto = 0
	}
	return r
}

// WriteDown is a merge's rollup write-down. recs must hold every version of
// one name at or below the merge's newest order: the merge holds the owner's
// oldest part, so no older version lies outside it. It drops every superseded
// version (all but each physical slot's winner), every ghost and every
// version gone reports (expired), and before that materializes each window
// whose event walk could read a dropped version: the parents, at every level
// above, of every epoch the dropped version's slot held, and recursively the
// slots of those parents. Each such window becomes a Mat (its value, at the
// order it was written, Upto its newest event) or a None (no value as of
// Upto). Older absence markers of a window go. keep reports the surviving
// inputs; mats are the new versions. Rollups stay a pure function of the
// stored versions: reads over keep + mats equal reads over recs. Seal-closed
// windows are written down too, so reads stop above their finer history while
// no newer event lies under them.
func WriteDown(c Config, recs []Version, gone func(int) bool) (keep []bool, mats []Version) {
	f := NewVersions(c, recs)
	keep = make([]bool, len(recs))
	drop := func(i int) { keep[i] = false }
	for i := range keep {
		keep[i] = true
	}
	dropped := false
	for _, m := range f.slots {
		for _, entry := range m {
			win := entry.record - 1
			for i := range entry.recordIndices {
				r, b := recs[i], recs[win]
				if r.Class == b.Class && r.Seq == b.Seq && r.Time == b.Time && r.Order == b.Order {
					if r.Mat && !b.Mat {
						win = i
					}
				} else if r.newer(b) {
					win = i
				}
			}
			for i := range entry.recordIndices {
				if i != win {
					drop(i)
					dropped = true
				}
			}
		}
	}
	for i, r := range recs {
		if r.Ghost || gone != nil && gone(i) {
			drop(i)
			dropped = true
		}
	}
	// A prefix merge also writes down every seal-closed window (a fallback
	// Mat) whose newest event is newer than its newest write-down, even when
	// nothing above was superseded. The next merge drops the fallback, which
	// the written-down window outranks; a late point brings a new fallback.
	need := map[[2]int64]bool{}
	var have map[[2]int64]uint64 // newest write-down per window, built on the first fallback
	for _, r := range recs {
		if !r.Mat || r.Upto != 0 {
			continue
		}
		if have == nil {
			have = map[[2]int64]uint64{}
			for _, x := range recs {
				if x.Mat || x.None {
					k := [2]int64{int64(x.Archive), x.Time}
					have[k] = max(have[k], x.Upto)
				}
			}
		}
		k := [2]int64{int64(r.Archive), r.Time}
		if ev := f.events[r.Archive][r.Time]; len(ev) > 0 && f.recs[ev[len(ev)-1]].Order > have[k] {
			need[k] = true
		}
	}
	if !dropped && len(need) == 0 {
		return keep, nil
	}
	type lslot struct {
		l int
		s int64
	}
	seen := map[lslot]bool{}
	var queue []lslot
	addParents := func(l int, t int64) {
		for a := l + 1; a < len(c.Archives); a++ {
			w := align(t, c.Archives[a].Step)
			need[[2]int64{int64(a), w}] = true
			if k := (lslot{a, slot(w, c.Archives[a])}); !seen[k] {
				seen[k] = true
				queue = append(queue, k)
			}
		}
	}
	for i, r := range recs {
		if keep[i] {
			continue
		}
		addParents(r.Archive, r.Time)
		if k := (lslot{r.Archive, slot(r.Time, c.Archives[r.Archive])}); !r.Ghost && !seen[k] {
			seen[k] = true
			queue = append(queue, k)
		}
	}
	for len(queue) > 0 {
		k := queue[0]
		queue = queue[1:]
		if entry, ok := f.slots[k.l][k.s]; ok {
			for w := range entry.windows {
				addParents(k.l, w)
			}
		}
	}
	top := uint64(math.MaxUint64)
	for k := range need {
		a, w := int(k[0]), k[1]
		v := f.valueAt(a, w, top)
		upto := uint64(0)
		if ev := f.events[a][w]; len(ev) > 0 {
			upto = f.recs[ev[len(ev)-1]].Order
		}
		if d, ok := f.stored(a, w, top); ok {
			upto = max(upto, d.Upto)
		}
		if u, ok := f.absent[k]; ok {
			upto = max(upto, u)
		}
		if !v.ok {
			if upto > 0 {
				mats = append(mats, Version{Archive: a, Time: w, Order: upto, Upto: upto, None: true})
			}
			continue
		}
		upto = max(upto, v.s.Sequence)
		mats = append(mats, Version{Archive: a, Time: w, Bits: v.s.Bits, Order: v.s.Sequence, Upto: upto, Mat: true})
	}
	// Map iteration order must not reach the output.
	slices.SortFunc(mats, func(x, y Version) int {
		if x.Archive != y.Archive {
			return x.Archive - y.Archive
		}
		return int(x.Time - y.Time)
	})
	for i, r := range recs {
		if r.None && (need[[2]int64{int64(r.Archive), r.Time}] || r.Upto < f.absent[[2]int64{int64(r.Archive), r.Time}]) {
			drop(i)
		}
	}
	return keep, mats
}

// Tick orders the sub-steps of one batch. Whisper applies a batch one target
// archive at a time, ascending: archive j's writes and their propagation see
// direct writes of the same batch to archives <= j only. A version's order is
// therefore (batch order, target archive). Ladders have at most 16 archives.
func Tick(order uint64, archive int) uint64 { return order<<4 | uint64(archive) }

// newer reports whether a (order, stored, time) wins a physical slot over b.
// Greatest order wins. In one batch Whisper applies the higher target archive
// after the lower archive's propagation, so a stored record beats a computed
// one of the same order; between equals the later (greater) time was written
// last in the ascending pass.
func newer(ao uint64, as bool, at int64, bo uint64, bs bool, bt int64) bool {
	if ao != bo {
		return ao > bo
	}
	if as != bs {
		return as
	}
	return at > bt
}

func (f *Versions) index() {
	n := len(f.c.Archives)
	f.slots = make([]map[int64]versionSlot, n)
	f.events = make([]map[int64][]int, n)
	for l := range n {
		f.slots[l], f.events[l] = map[int64]versionSlot{}, map[int64][]int{}
	}
	addWindow := func(l int, w int64, record int) {
		s := slot(w, f.c.Archives[l])
		slots := f.slots[l]
		entry, ok := slots[s]
		if !ok {
			slots[s] = versionSlot{window: w, record: record}
			return
		}
		if record != 0 && entry.record == 0 {
			entry.record, record = record, 0
			slots[s] = entry
		}
		if record == 0 && w == entry.window {
			return
		}
		if entry.more == nil {
			entry.more = &versionSlotOverflow{}
			slots[s] = entry
		}
		if record != 0 {
			entry.more.records = append(entry.more.records, record-1)
		}
		if w != entry.window {
			if entry.more.windows == nil {
				entry.more.windows = map[int64]struct{}{}
			}
			entry.more.windows[w] = struct{}{}
		}
	}
	f.orders = f.orders[:0]
	f.absent = map[[2]int64]uint64{}
	f.passes = map[uint64][]Version{}
	f.memoC = map[[2]uint64]bool{}
	for i, r := range f.recs {
		if !r.Mat && !r.None {
			f.passes[r.Order] = append(f.passes[r.Order], r)
		}
		if r.None {
			k := [2]int64{int64(r.Archive), r.Time}
			f.absent[k] = max(f.absent[k], r.Upto)
			f.orders = append(f.orders, r.Upto)
			addWindow(r.Archive, r.Time, 0)
			continue
		}
		if !r.Ghost {
			addWindow(r.Archive, r.Time, i+1)
		}
		f.orders = append(f.orders, r.Order)
		for a := r.Archive + 1; a < n; a++ {
			w := align(r.Time, f.c.Archives[a].Step)
			addWindow(a, w, 0)
			if !r.Mat {
				f.events[a][w] = append(f.events[a][w], i)
			}
		}
	}
	slices.Sort(f.orders)
	f.orders = slices.Compact(f.orders)
	for a := range f.events {
		for w, ev := range f.events[a] {
			slices.SortFunc(ev, func(i, j int) int {
				x, y := f.recs[i], f.recs[j]
				return cmp.Or(cmp.Compare(x.Order, y.Order), cmp.Compare(y.Class, x.Class), cmp.Compare(y.Seq, x.Seq))
			})
			f.events[a][w] = slices.CompactFunc(ev, func(i, j int) bool { return f.recs[i].Order == f.recs[j].Order })
		}
	}
	f.memoV, f.memoS = map[[3]int64]slotValue{}, map[[3]int64]slotValue{}
}

// norm maps asOf to the newest stored order at or below it, so equal stored
// prefixes share memo entries.
func (f *Versions) norm(asOf uint64) uint64 {
	i := sort.Search(len(f.orders), func(i int) bool { return f.orders[i] > asOf })
	if i == 0 {
		return 0
	}
	return f.orders[i-1]
}

// stored returns the newest stored version of window w at level a at or
// before asOf (raw direct write or materialized value).
func (f *Versions) stored(a int, w int64, asOf uint64) (Version, bool) {
	var best Version
	has := false
	for i := range f.slots[a][slot(w, f.c.Archives[a])].recordIndices {
		r := f.recs[i]
		if r.Time != w || r.Order > asOf {
			continue
		}
		if !has || r.newer(best) || r.Class == best.Class && r.Seq == best.Seq && r.Order == best.Order && r.Mat {
			best, has = r, true
		}
	}
	return best, has
}

// valueAt is the newest event with order <= asOf whose visible finer slots
// pass XFF, or the stored version when it was written at/after that event.
// Failed XFF keeps the older value, so the walk continues to older events.
func (f *Versions) valueAt(a int, w int64, asOf uint64) slotValue {
	asOf = f.norm(asOf)
	mk := [3]int64{int64(a), w, int64(asOf)}
	if v, ok := f.memoV[mk]; ok {
		return v
	}
	d, hasD := f.stored(a, w, asOf)
	ev := f.events[a][w]
	result := slotValue{}
	stop := uint64(0)
	if hasD {
		result = slotValue{Sample{d.Time, d.Bits, d.Order}, !d.Mat, true, d.Seq, d.Class}
		stop = d.Upto
	}
	if u, ok := f.absent[[2]int64{int64(a), w}]; ok && u <= asOf {
		stop = max(stop, u)
	}
	first := true
	for j := len(ev) - 1; j >= 0; j-- {
		event := f.recs[ev[j]]
		o := event.Order
		if o > asOf {
			continue
		}
		if o <= stop {
			break
		}
		if !f.chain(a, o) {
			continue
		}
		if !first {
			f.stats.deepWalks++
		}
		first = false
		f.stats.walks++
		samples := f.inputsAt(a-1, w, f.c.Archives[a].Step, o)
		if p, ok := AggregateWindow(f.c, a, w, samples); ok {
			p.Sequence = o
			candidate := slotValue{p, false, true, event.Seq, event.Class}
			if !result.ok || candidate.class > result.class || candidate.class == result.class && candidate.seq >= result.seq {
				result = candidate
			}
			break
		}
	}
	f.memoV[mk] = result
	return result
}

// chain is Whisper's propagation stop: a pass reaches level a only if it wrote
// some window at every level between its target archive and a.
func (f *Versions) chain(a int, tick uint64) bool {
	pass := f.passes[tick]
	if len(pass) == 0 {
		return true
	}
	for l := pass[0].Archive + 1; l < a; l++ {
		mk := [2]uint64{tick, uint64(l)}
		wrote, ok := f.memoC[mk]
		if !ok {
			step := f.c.Archives[l].Step
			for _, r := range pass {
				if v := f.valueAt(l, align(r.Time, step), tick); v.ok && !v.stored && v.s.Sequence == tick {
					wrote = true
					break
				}
			}
			f.memoC[mk] = wrote
		}
		if !wrote {
			return false
		}
	}
	return true
}

// inputsAt returns level l's visible winners inside [w, w+span) at order o.
func (f *Versions) inputsAt(l int, w, span int64, o uint64) []Sample {
	al := f.c.Archives[l]
	var samples []Sample
	for ts := w; ts < w+span; ts += al.Step {
		if v := f.slotAt(l, slot(ts, al), o); v.ok && v.s.Time == ts {
			samples = append(samples, v.s)
		}
	}
	return samples
}

// slotAt is the content of physical slot s at level l after events <= o.
func (f *Versions) slotAt(l int, s int64, o uint64) slotValue {
	o = f.norm(o)
	mk := [3]int64{int64(l), s, int64(o)}
	if v, ok := f.memoS[mk]; ok {
		return v
	}
	best := slotValue{}
	consider := func(v slotValue) {
		isNewer := newer(v.s.Sequence, v.stored, v.s.Time, best.s.Sequence, best.stored, best.s.Time)
		if v.s.Time == best.s.Time && (v.class != best.class || v.seq != best.seq) {
			isNewer = v.class > best.class || v.class == best.class && v.seq > best.seq
		}
		if f.timeFirst && v.s.Time != best.s.Time {
			isNewer = v.s.Time > best.s.Time
		}
		if v.ok && (!best.ok || isNewer) {
			best = v
		}
	}
	entry, occupied := f.slots[l][s]
	for i := range entry.recordIndices {
		// A materialized value competes for its slot as the computed value it
		// stands for; a raw direct write of the same batch was applied later.
		if r := f.recs[i]; r.Order <= o {
			consider(slotValue{Sample{r.Time, r.Bits, r.Order}, !r.Mat, true, r.Seq, r.Class})
		}
	}
	if l > 0 && occupied {
		for w := range entry.windows {
			consider(f.valueAt(l, w, o))
		}
	}
	f.memoS[mk] = best
	return best
}

// OpenSlot is ScanWindows for the single window w.
func OpenSlot(c Config, a int, w int64, load func(l int, first, last int64, from uint64) ([]Record, error)) (Sample, bool, error) {
	var out Sample
	var found bool
	err := ScanWindows(c, a, [][2]int64{{w, w + c.Archives[a].Step}}, func(dst []Version, l int, first, last int64, from uint64) ([]Version, error) {
		rs, err := load(l, first, last, from)
		for _, r := range rs {
			dst = append(dst, r.Version())
		}
		return dst, err
	}, func(p Sample) { out, found = p, true })
	return out, found, err
}

// ScanWindows resolves aligned time ranges [start, end) of coarse level a
// (at most one window per physical slot), visiting only occupied slots in
// physical slot order. Empty windows require no allocation or evaluation.
// load(dst, l, first, last, from) appends every stored record version of level l
// in physical slots [first, last) from the parts that may hold a batch order
// >= from (from 0: every part). The read loads the windows' own slots first
// and descends only into windows that are not settled, level by level. A
// window is settled by a window value a merge wrote down (Upto > 0) while no
// stored version under it is newer than that Upto: the value then accounts
// for the window's whole history, so its finer slots are never read. The
// seal's fallback windows settle nothing (they carry the seal's divergences).
// Each level's physical range is loaded once for all windows (one load per
// contiguous run of slots), and once more for the settle check. Every window
// is computed by Versions, the function the seal and merges use, so the read
// equals Versions over every version under the window (WindowRanges).
func ScanWindows(c Config, a int, ranges [][2]int64, load func(dst []Version, l int, first, last int64, from uint64) ([]Version, error), visit func(p Sample), timeFirst ...bool) error {
	// The descent tracks time spans still open, not windows: a long range
	// has few spans but a huge number of finer windows.
	type span struct{ lo, hi int64 }
	inside := func(spans []span, t int64) bool {
		i, _ := slices.BinarySearchFunc(spans, t, func(s span, t int64) int { return cmp.Compare(s.hi, t+1) })
		return i < len(spans) && spans[i].lo <= t
	}
	// Visit the union of physical slots for a level, one contiguous run at a time.
	visitRuns := func(l int, spans []span, visit func(first, last int64) error) error {
		al := c.Archives[l]
		var runs [][2]int64
		for _, s := range spans {
			n := (s.hi - s.lo) / al.Step
			if n >= al.Count {
				runs = append(runs, [2]int64{0, al.Count})
				continue
			}
			first := slot(s.lo, al)
			runs = append(runs, [2]int64{first, min(first+n, al.Count)})
			if first+n > al.Count {
				runs = append(runs, [2]int64{0, first + n - al.Count})
			}
		}
		slices.SortFunc(runs, func(x, y [2]int64) int { return cmp.Compare(x[0], y[0]) })
		for i := 0; i < len(runs); {
			first, last := runs[i][0], runs[i][1]
			for i++; i < len(runs) && runs[i][0] <= last; i++ {
				last = max(last, runs[i][1])
			}
			if err := visit(first, last); err != nil {
				return err
			}
		}
		return nil
	}
	var open []span
	for _, r := range ranges {
		if r[0] < r[1] {
			open = append(open, span{r[0], r[1]})
		}
	}
	slices.SortFunc(open, func(x, y span) int { return cmp.Compare(x.lo, y.lo) })
	requested := open
	var recs, scratch []Version
	var top int
	for l := a; l >= 0 && len(open) > 0; l-- {
		al := c.Archives[l]
		upto := map[int64]uint64{}
		if err := visitRuns(l, open, func(first, last int64) error {
			before := len(recs)
			loaded, err := load(recs, l, first, last, 0)
			if err != nil {
				return err
			}
			recs = loaded
			if l > 0 {
				for _, r := range recs[before:] {
					if r.Mat && r.Upto > 0 && inside(open, r.Time) {
						upto[r.Time] = max(upto[r.Time], r.Upto)
					}
				}
			}
			return nil
		}); err != nil {
			return err
		}
		if l == a {
			top = len(recs)
		}
		if len(upto) == 0 {
			continue
		}
		// Settle check: one read per finer level, from the oldest Upto any
		// written-down window of this level needs.
		from := uint64(math.MaxUint64)
		var cand []span
		for _, t := range slices.Sorted(maps.Keys(upto)) {
			from = min(from, upto[t])
			cand = append(cand, span{t, t + al.Step})
		}
		for j := l - 1; j >= 0 && len(upto) > 0; j-- {
			if err := visitRuns(j, cand, func(first, last int64) error {
				loaded, err := load(scratch[:0], j, first, last, from>>4)
				if err != nil {
					return err
				}
				scratch = loaded
				for _, r := range scratch {
					t := align(r.Time, al.Step)
					if u, ok := upto[t]; ok && r.Order > u {
						delete(upto, t)
					}
				}
				return nil
			}); err != nil {
				return err
			}
		}
		// Settled windows leave the open spans.
		done := slices.Sorted(maps.Keys(upto))
		var next []span
		for _, s := range open {
			lo := s.lo
			i, _ := slices.BinarySearch(done, s.lo)
			for ; i < len(done) && done[i] < s.hi; i++ {
				if lo < done[i] {
					next = append(next, span{lo, done[i]})
				}
				lo = done[i] + al.Step
			}
			if lo < s.hi {
				next = append(next, span{lo, s.hi})
			}
		}
		open = next
	}
	al := c.Archives[a]
	requestsSlot := func(s int64) bool {
		for _, r := range requested {
			w := r.lo + ((s-slot(r.lo, al)+al.Count)%al.Count)*al.Step
			if w < r.hi {
				return true
			}
		}
		return false
	}
	// Wrapped finer slots can contain events whose parent slot was not
	// requested. In requested slots, require coverage by every stored value
	// of the same epoch. An uncovered event may read any of the finer inputs,
	// so keep the full history in that case.
	eval := recs[:top]
	if top < len(recs) {
		covered := make(map[int64]uint64, top)
		for _, r := range eval {
			if r.None || r.Ghost {
				continue
			}
			if upto, ok := covered[r.Time]; ok {
				covered[r.Time] = min(upto, r.Upto)
			} else {
				covered[r.Time] = r.Upto
			}
		}
		for _, r := range recs[top:] {
			if r.None || r.Mat {
				continue
			}
			w := align(r.Time, al.Step)
			if r.Order > covered[w] && requestsSlot(slot(w, al)) {
				eval = recs
				break
			}
		}
	}
	if len(eval) == 0 {
		return nil
	}
	versions := NewVersions(c, eval, timeFirst...)
	for _, s := range slices.Sorted(maps.Keys(versions.slots[a])) {
		if requestsSlot(s) {
			if p, ok := versions.SlotValue(a, s); ok {
				visit(p)
			}
		}
	}
	return nil
}
