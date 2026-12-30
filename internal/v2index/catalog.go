// Package v2index publishes immutable live-name views for carbonserver discovery.
// It is a projection, not an ID allocator, durable catalog or expiry authority.
package v2index

import (
	"context"
	"encoding/binary"
	"errors"
	"iter"
	"math/bits"
	"runtime"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/klauspost/compress/s2"
)

// Source returns a detached, immutable host-wide union of live catalog names.
// Revisions increase on every membership change, including expiry/recreation.
// Implementations must not expose mutable producer-local NameCatalog state.
type Source interface{ Snapshot() *Snapshot }

// levelFanout bounds the number of sorted levels: every level is more than
// levelFanout times larger than the next one, so a 17M-name view keeps about
// log_8(17M/10k) = 4 levels and each name is rewritten O(levelFanout*log N)
// times. It is a variable only so the layout scale test can compare fanouts.
var levelFanout = 8

// Snapshot may be held by readers after the source publishes a replacement.
// Names live in a few immutable, sorted, pairwise disjoint levels (largest
// first). A publication shares untouched levels with the preceding view, like
// small LSM parts that merge later, instead of copying every name.
type Snapshot struct {
	revision uint64
	levels   []*level
	n        int
}

func (s *Snapshot) Revision() uint64 { return s.revision }
func (s *Snapshot) Len() int         { return s.n }
func (s *Snapshot) Levels() int      { return len(s.levels) }
func (s *Snapshot) Names() iter.Seq[string] {
	return func(yield func(string) bool) {
		c := s.seek("")
		for {
			name, level := c.peek()
			if level < 0 || !yield(string(name)) {
				return
			}
			c.advance(level)
		}
	}
}

// EqualNames compares a sorted, unique candidate without materializing another
// copy of this immutable view. This is used by the periodic discovery refresh.
func (s *Snapshot) EqualNames(names []string) bool {
	if len(names) != s.n {
		return false
	}
	c := s.seek("")
	for _, want := range names {
		name, level := c.peek()
		if level < 0 || string(name) != want {
			return false
		}
		c.advance(level)
	}
	return true
}

// blockNames is the maximum number of names in one compressed block.
const blockNames = 512

// A run stores immutable blocks. The first name is available directly to
// binary search. The remaining names are front-coded and compressed in one
// block so an iterator only decodes the blocks it visits.
type run struct {
	blocks [][]byte
	n      int
}

// level is a run minus its removed names: sorted positions in the run. A
// removal never rewrites a run; the next merge of that run drops the names.
type level struct {
	*run
	dead []uint32
}

func (l *level) live() int { return l.n - len(l.dead) }

// levelWriter appends names in strictly increasing order.
type levelWriter struct {
	r        run
	prev     []byte
	block    []byte
	firstEnd int
	encoded  []byte
}

func (w *levelWriter) add(name []byte) {
	if w.r.n%blockNames == 0 {
		w.flush()
		w.block = binary.AppendUvarint(w.block[:0], uint64(len(name)))
		w.block = append(w.block, name...)
		w.firstEnd = len(w.block)
	} else {
		shared := sharedPrefix(w.prev, name)
		w.block = binary.AppendUvarint(w.block, uint64(shared))
		w.block = binary.AppendUvarint(w.block, uint64(len(name)-shared))
		w.block = append(w.block, name[shared:]...)
	}
	w.prev = append(w.prev[:0], name...)
	w.r.n++
}

func (w *levelWriter) flush() {
	if len(w.block) == 0 {
		return
	}
	w.encoded = s2.Encode(w.encoded[:0], w.block[w.firstEnd:])
	data := make([]byte, w.firstEnd+len(w.encoded))
	copy(data, w.block[:w.firstEnd])
	copy(data[w.firstEnd:], w.encoded)
	w.r.blocks = append(w.r.blocks, data)
	w.block = w.block[:0]
}

// sharedPrefix compares eight bytes at a time: names share long prefixes.
func sharedPrefix(a, b []byte) int {
	n := min(len(a), len(b))
	i := 0
	for ; i+8 <= n; i += 8 {
		if x := binary.LittleEndian.Uint64(a[i:]) ^ binary.LittleEndian.Uint64(b[i:]); x != 0 {
			return i + bits.TrailingZeros64(x)/8
		}
	}
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

func (w *levelWriter) finish() *run {
	w.flush()
	r := w.r
	return &r
}

// newRun encodes sorted names in parallel spans aligned to block boundaries.
func newRun(names []string) *run {
	spans := parallelSpans(len(names), blockNames)
	runs := make([]*run, len(spans))
	eachSpan(spans, func(i int, lo, hi int) {
		var w levelWriter
		w.r.blocks = make([][]byte, 0, (hi-lo+blockNames-1)/blockNames)
		for _, name := range names[lo:hi] {
			w.add([]byte(name))
		}
		runs[i] = w.finish()
	})
	if len(runs) == 1 {
		return runs[0]
	}
	out := &run{n: len(names), blocks: make([][]byte, 0, (len(names)+blockNames-1)/blockNames)}
	for _, r := range runs {
		out.blocks = append(out.blocks, r.blocks...)
	}
	return out
}

// parallelSpans splits n items into up to GOMAXPROCS spans whose bounds are
// multiples of align; below parallelMin items it returns one span.
func parallelSpans(n, align int) [][2]int {
	parts := min(runtime.GOMAXPROCS(0), n/parallelMin)
	if parts <= 1 {
		return [][2]int{{0, n}}
	}
	step := (n/parts + align - 1) / align * align
	var spans [][2]int
	for lo := 0; lo < n; lo += step {
		spans = append(spans, [2]int{lo, min(lo+step, n)})
	}
	return spans
}

func eachSpan(spans [][2]int, fn func(i, lo, hi int)) {
	if len(spans) == 1 {
		fn(0, spans[0][0], spans[0][1])
		return
	}
	var wg sync.WaitGroup
	for i, s := range spans {
		wg.Go(func() { fn(i, s[0], s[1]) })
	}
	wg.Wait()
}

// parallelMin keeps incremental publications serial.
const parallelMin = 1 << 16

func newLevel(names []string) *level { return &level{run: newRun(names)} }

// levelIter decodes one level forward, skipping removed names; key is valid
// after a true step.
type levelIter struct {
	l       *level
	i       int // entries consumed
	d       int // first dead position >= i
	off     int // offset in decoded
	payload []byte
	decoded []byte
	key     []byte
	valid   bool
}

func (it *levelIter) next() bool {
	for it.i < it.l.n {
		switch it.i % blockNames {
		case 0:
			first, payload := splitBlock(it.l.blocks[it.i/blockNames])
			it.key = append(it.key[:0], first...)
			it.payload = payload
		case 1:
			var err error
			it.decoded, err = s2.Decode(it.decoded[:0], it.payload)
			if err != nil {
				panic(err) // blocks are encoded in memory by levelWriter
			}
			it.off = 0
			fallthrough
		default:
			shared, k := binary.Uvarint(it.decoded[it.off:])
			it.off += k
			size, k := binary.Uvarint(it.decoded[it.off:])
			it.off += k
			it.key = append(it.key[:shared], it.decoded[it.off:it.off+int(size)]...)
			it.off += int(size)
		}
		p := uint32(it.i)
		it.i++
		for it.d < len(it.l.dead) && it.l.dead[it.d] < p {
			it.d++
		}
		if it.d < len(it.l.dead) && it.l.dead[it.d] == p {
			continue
		}
		it.valid = true
		return true
	}
	it.valid = false
	return false
}

func splitBlock(block []byte) (first, payload []byte) {
	size, n := binary.Uvarint(block)
	end := n + int(size)
	return block[n:end], block[end:]
}

// first returns block b's first name without decoding its payload.
func (r *run) first(b int) []byte {
	first, _ := splitBlock(r.blocks[b])
	return first
}

// at appends name i to dst[:0]. Blocks hold a fixed number of names, so a
// position decodes at most one block (no scan), like a mergeset item lookup.
func (r *run) at(i int, dst []byte) []byte {
	it := levelIter{l: &level{run: r}, i: i / blockNames * blockNames, key: dst[:0]}
	for it.i <= i {
		it.next()
	}
	return it.key
}

// skipTo moves forward to the first name >= key; false at the end.
func (it *levelIter) skipTo(key string) bool {
	if it.valid && string(it.key) >= key {
		return true
	}
	// Jump to the last unstarted block whose first name is <= key. Keys are
	// usually near (sorted batches, directory skips), so gallop first.
	start := (it.i + blockNames - 1) / blockNames
	lo, hi := start, start
	if start == 0 {
		hi = len(it.l.blocks) // a fresh seek binary-searches every block
	}
	for step := 1; hi < len(it.l.blocks) && string(it.l.first(hi)) <= key; step <<= 1 {
		lo, hi = hi+1, hi+step
	}
	hi = min(hi, len(it.l.blocks))
	b := lo + sort.Search(hi-lo, func(j int) bool { return string(it.l.first(lo+j)) > key }) - 1
	if b >= start && b*blockNames > it.i {
		it.i = b * blockNames
		p := uint32(it.i)
		it.d = sort.Search(len(it.l.dead), func(j int) bool { return it.l.dead[j] >= p })
	}
	for it.next() {
		if string(it.key) >= key {
			return true
		}
	}
	return false
}

// find reports, for each sorted key the run holds (removed or not), the key
// index and the name position. Each search starts at the previous match.
func (r *run) find(keys []string, found func(i, pos int)) {
	it := levelIter{l: &level{run: r}}
	for i, key := range keys {
		if !it.skipTo(key) {
			return
		}
		if string(it.key) == key {
			found(i, it.i-1)
		}
	}
}

// cursor walks the disjoint levels in global sorted order.
type cursor struct{ its []levelIter }

func (s *Snapshot) seek(key string) cursor {
	c := cursor{its: make([]levelIter, len(s.levels))}
	for i, l := range s.levels {
		c.its[i].l = l
		c.its[i].skipTo(key)
	}
	return c
}

// peek returns the smallest remaining name and its level. The name is valid
// until that level advances.
func (c *cursor) peek() ([]byte, int) {
	best := -1
	for i := range c.its {
		if c.its[i].valid && (best < 0 || string(c.its[i].key) < string(c.its[best].key)) {
			best = i
		}
	}
	if best < 0 {
		return nil, -1
	}
	return c.its[best].key, best
}

func (c *cursor) advance(level int) { c.its[level].next() }

// skipTo advances every level to its first name >= key.
func (c *cursor) skipTo(key string) {
	for i := range c.its {
		c.its[i].skipTo(key)
	}
}

// Catalog is a single-writer projection; Snapshot is safe concurrently.
// Publish, PublishCore, Apply* and Close must not overlap: the writer state
// (the background merge job) has no lock, and an overlapping writer panics
// like a concurrent Go map write. Calls from different goroutines are fine
// when they are ordered (one owner at a time).
// Publish/Apply belong at the catalog publication boundary, never per point.
// Recovery may publish its first view after discovery is attached.
//
// The largest (base) level is rewritten only by one background merge, never
// inside Publish's successor Apply calls, so publication latency does not
// grow with the host's name count. Apply installs a finished merge.
type Catalog struct {
	current atomic.Pointer[Snapshot]
	writer  atomic.Bool // a Publish, Apply or Close is running
	job     *baseMerge
}

// own asserts the single-writer contract and returns its release.
func (c *Catalog) own() func() {
	if !c.writer.CompareAndSwap(false, true) {
		panic("v2 index: concurrent catalog writers")
	}
	return func() { c.writer.Store(false) }
}

// baseMerge rewrites inputs (the base, then level 1 if any) into one run.
// Inputs are captured with their removed names at start.
type baseMerge struct {
	inputs []*level
	done   chan struct{}
	cancel context.CancelFunc
	out    *run // nil when canceled
}

func (c *Catalog) Snapshot() *Snapshot {
	if s := c.current.Load(); s != nil {
		return s
	}
	return &Snapshot{}
}

// sortedNames validates names once and returns them sorted and unique.
// Sorted, unique input (the startup publication) is returned as is: no copy,
// no sort. Callers must not modify the result.
func sortedNames(names []string) ([]string, error) {
	spans := parallelSpans(len(names), 1)
	invalid, unsorted := make([]bool, len(spans)), make([]bool, len(spans))
	eachSpan(spans, func(s, lo, hi int) {
		for i := lo; i < hi; i++ {
			name := names[i]
			if invalidName(name) {
				invalid[s] = true
				return
			}
			unsorted[s] = unsorted[s] || (i > 0 && names[i-1] >= name)
		}
	})
	if slices.Contains(invalid, true) {
		return nil, errors.New("v2 index: name has no classic metric path")
	}
	if !slices.Contains(unsorted, true) {
		return names, nil
	}
	out := slices.Clone(names)
	slices.Sort(out)
	return slices.Compact(out), nil
}

// Publish replaces all names atomically. Stale publications fail closed.
// Names and the input slice may be reused after return.
func (c *Catalog) Publish(revision uint64, names []string) error {
	defer c.own()()
	old := c.Snapshot()
	if revision <= old.revision {
		return errors.New("v2 index: stale catalog revision")
	}
	next, err := sortedNames(names)
	if err != nil {
		return err
	}
	snapshot := &Snapshot{revision: revision, n: len(next)}
	if len(next) > 0 {
		snapshot.levels = []*level{{run: newRun(next)}}
	}
	c.current.Store(snapshot)
	return nil
}

// Apply adds admitted names and removes committed expiry names in one view.
// Removal wins within a batch. The serial owner must fence stale expiry against
// recreated names before calling Apply. This projection cannot decide liveness.
func (c *Catalog) Apply(revision uint64, add, remove []string) error {
	return c.ApplyBeforePublish(revision, add, remove, nil)
}

// ApplyBeforePublish prepares the incremental membership merge privately. The
// callback fences dependent quota state before the immutable view is exposed.
func (c *Catalog) ApplyBeforePublish(revision uint64, add, remove []string, before func(*Snapshot) error) error {
	return c.ApplyBeforePublishContext(context.Background(), revision, add, remove, before)
}

// ApplyBeforePublishContext also cancels a large merge during daemon shutdown.
// Its cost is O(changed names * levels * log N) plus merges of the small
// heap levels; the base is merged in the background. Removed names become
// positions in their level, so no run is rewritten for a removal.
func (c *Catalog) ApplyBeforePublishContext(ctx context.Context, revision uint64, add, remove []string, before func(*Snapshot) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	defer c.own()()
	old := c.install(c.Snapshot(), false)
	if revision <= old.revision {
		return errors.New("v2 index: stale catalog revision")
	}
	snapshot, err := c.apply(ctx, old, revision, add, remove)
	if err != nil || snapshot == nil {
		return err
	}
	if before != nil {
		if err := before(snapshot); err != nil {
			return err
		}
	}
	c.current.Store(snapshot)
	c.startBaseMerge(snapshot.levels)
	return nil
}

// apply returns old plus add minus remove (nil without a membership change).
func (c *Catalog) apply(ctx context.Context, old *Snapshot, revision uint64, add, remove []string) (*Snapshot, error) {
	additions, err := sortedNames(add)
	if err != nil {
		return nil, err
	}
	deletions := slices.Clone(remove)
	slices.Sort(deletions)
	deletions = slices.Compact(deletions)
	// Removal wins within a batch; names already present are not new.
	removed := make([]bool, len(additions))
	k := 0
	for i, name := range additions {
		k += sort.SearchStrings(deletions[k:], name)
		removed[i] = k < len(deletions) && deletions[k] == name
	}
	drop := slices.Clone(removed)
	levels := make([]*level, 0, len(old.levels)+1)
	n, changed := old.n, false
	for _, l := range old.levels {
		// A name is in at most one run, live or removed.
		var revive, kill []uint32
		l.find(additions, func(i, pos int) {
			drop[i] = true
			if !removed[i] && isDead(l.dead, pos) {
				revive = append(revive, uint32(pos))
			}
		})
		l.find(deletions, func(i, pos int) {
			if !isDead(l.dead, pos) {
				kill = append(kill, uint32(pos))
			}
		})
		if len(revive)+len(kill) > 0 {
			l = &level{run: l.run, dead: mergeDead(l.dead, kill, revive)}
			n, changed = n+len(revive)-len(kill), true
		}
		levels = append(levels, l)
	}
	var fresh []string
	for i, name := range additions {
		if !drop[i] {
			fresh = append(fresh, name)
		}
	}
	if len(fresh) == 0 && !changed {
		return nil, nil
	}
	if len(fresh) > 0 {
		levels, n = append(levels, newLevel(fresh)), n+len(fresh)
	}
	floor := 1
	if c.job != nil {
		floor = len(c.job.inputs)
	}
	if levels, err = compact(ctx, levels, floor); err != nil {
		return nil, err
	}
	return &Snapshot{revision: revision, levels: levels, n: n}, nil
}

func isDead(dead []uint32, pos int) bool {
	_, ok := slices.BinarySearch(dead, uint32(pos))
	return ok
}

// mergeDead returns dead plus kill minus revive (all sorted) as a new slice:
// published levels are immutable.
func mergeDead(dead, kill, revive []uint32) []uint32 {
	out := make([]uint32, 0, len(dead)+len(kill))
	for _, p := range dead {
		if !slices.Contains(revive, p) {
			out = append(out, p)
		}
	}
	out = append(out, kill...)
	slices.Sort(out)
	return out
}

// compact merges a level into its predecessor until every level from floor
// on is more than levelFanout times smaller than the one before it. Levels
// below floor (the base, and level 1 while the background merge reads it)
// are never merged here. The input slice is private.
func compact(ctx context.Context, levels []*level, floor int) ([]*level, error) {
	for i := len(levels) - 1; i >= floor; {
		if levels[i].live() == 0 {
			levels = slices.Delete(levels, i, i+1)
			i = len(levels) - 1
			continue
		}
		if i == floor {
			break // keep the protected predecessor unchanged
		}
		if levels[i].n*levelFanout < levels[i-1].n {
			i--
			continue
		}
		var w levelWriter
		if err := mergeInto(ctx, &w, levels[i-1], levels[i]); err != nil {
			return nil, err
		}
		levels[i-1] = &level{run: w.finish()}
		levels = slices.Delete(levels, i, i+1)
		i = len(levels) - 1
	}
	return levels, nil
}

// mergeInto writes the live names of a and b (b may be nil) in order.
func mergeInto(ctx context.Context, w *levelWriter, a, b *level) error {
	if b == nil {
		b = &level{run: &run{}}
	}
	x, y := levelIter{l: a}, levelIter{l: b}
	x.next()
	y.next()
	for x.valid || y.valid {
		if (x.i+y.i)&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if !y.valid || (x.valid && string(x.key) < string(y.key)) {
			w.add(x.key)
			x.next()
		} else {
			w.add(y.key)
			y.next()
		}
	}
	return nil
}

// startBaseMerge rewrites the base with level 1 once level 1 reaches
// 1/levelFanout of it, or once that many of the base's names were removed.
func (c *Catalog) startBaseMerge(levels []*level) {
	if c.job != nil || len(levels) == 0 {
		return
	}
	base, k := levels[0], min(len(levels), 2)
	grown := k == 2 && levels[1].n*levelFanout >= base.n
	if !grown && len(base.dead)*levelFanout < base.n {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	j := &baseMerge{inputs: slices.Clone(levels[:k]), done: make(chan struct{}), cancel: cancel}
	c.job = j
	go func() {
		defer close(j.done)
		var b *level
		if k == 2 {
			b = j.inputs[1]
		}
		var w levelWriter
		if mergeInto(ctx, &w, j.inputs[0], b) == nil {
			j.out = w.finish()
		}
	}()
}

// install publishes a finished background merge with the same membership.
// Names removed or revived in the inputs while the merge ran are carried
// over: removals as positions in the new base, revivals as a fresh level.
func (c *Catalog) install(old *Snapshot, wait bool) *Snapshot {
	j := c.job
	if j == nil {
		return old
	}
	if wait {
		<-j.done
	} else {
		select {
		case <-j.done:
		default:
			return old
		}
	}
	c.job = nil
	stale := j.out == nil || len(old.levels) < len(j.inputs) // canceled or replaced
	for i := 0; !stale && i < len(j.inputs); i++ {
		stale = old.levels[i].run != j.inputs[i].run // a Publish replaced the inputs
	}
	if stale {
		c.startBaseMerge(old.levels)
		return old
	}
	k := len(j.inputs)
	base := &level{run: j.out}
	var revived []string
	var buf []byte
	for i, in := range j.inputs {
		was, now := in.dead, old.levels[i].dead
		for _, p := range now {
			if !isDead(was, int(p)) {
				buf = in.at(int(p), buf)
				base.run.find([]string{string(buf)}, func(_, pos int) { base.dead = append(base.dead, uint32(pos)) })
			}
		}
		for _, p := range was {
			if !isDead(now, int(p)) {
				buf = in.at(int(p), buf)
				revived = append(revived, string(buf))
			}
		}
	}
	slices.Sort(base.dead)
	levels := []*level{base}
	if len(revived) > 0 {
		slices.Sort(revived)
		levels = append(levels, newLevel(revived))
	}
	levels = append(levels, old.levels[k:]...)
	levels, _ = compact(context.Background(), levels, 1) // cannot be canceled
	s := &Snapshot{revision: old.revision, levels: levels, n: old.n}
	c.current.Store(s)
	c.startBaseMerge(levels) // names that arrived meanwhile may be due
	return s
}

// Close stops a running background merge. The catalog stays readable.
func (c *Catalog) Close() {
	defer c.own()()
	if j := c.job; j != nil {
		j.cancel()
		<-j.done
		c.job = nil
	}
}
