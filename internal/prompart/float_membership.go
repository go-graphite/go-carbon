package prompart

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"sort"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

const ownerChunkRange = int64(2 * time.Hour / time.Millisecond)
const ownerLateChunkSamples = 32
const ownerMembershipBatchSize = 256

type ownerMembershipRow struct {
	part      *sealedPart
	run       run
	ordinal   int
	partOrder int
	late      prom.LateSamples
	index     *ownerMembershipIndex
	active    *activeSelectGroup
}

type ownerMembershipSeries struct {
	key  labels.Labels
	rows []ownerMembershipRow
}

type ownerMembershipWork struct {
	inOrder []sample
	late    []sample
	found   bool
}

type ownerMembershipTask struct {
	row    *ownerMembershipRow
	series int
}

// ownerMembership resolves series whose logical chunks cross the window,
// including gaps where the physical sample read returned nothing.
func (r *Reader) ownerMembership(ctx context.Context, blocks []sealedBlock, plan selectPlan, accounting *queryAccounting, present map[string]struct{}) ([]storage.Series, error) {
	window := plan.window
	scan := sourceWindow{start: ownerChunkRangeStart(window.start), end: ownerChunkRangeEnd(window.end)}
	sameRange := scan.start == ownerChunkRangeStart(window.end)
	byKey := make(map[string]int)
	var candidates []ownerMembershipCandidate
	var lateBySeries map[int]ownerLateMembership
	builder := labels.NewScratchBuilder(16)
	var keyBuf []byte
	var scratch labels.Labels
	rowKey := func(row ownerMembershipRow) labels.Labels {
		if row.active != nil {
			return row.active.key
		}
		if index, ok := row.part.index.(*floatQueryIndex); ok && !index.mappedSymbols() {
			index.buildLabels(row.ordinal, &builder)
			builder.Overwrite(&scratch)
			return scratch
		}
		return row.part.labelsAt(row.ordinal, &builder)
	}
	err := r.visitOwnerRows(ctx, blocks, plan, scan, func(row ownerMembershipRow) error {
		if row.active != nil && row.active.hasSamples {
			return nil
		}
		key := rowKey(row)
		keyBuf = key.Bytes(keyBuf)
		if _, ok := present[string(keyBuf)]; ok {
			return nil
		}
		i, ok := byKey[string(keyBuf)]
		if !ok {
			i = len(candidates)
			byKey[string(keyBuf)] = i
			if index, ok := row.part.index.(*floatQueryIndex); ok && !index.mappedSymbols() {
				key = key.Copy()
			}
			candidates = append(candidates, ownerMembershipCandidate{key: key})
		}
		c := &candidates[i]
		c.observe(row, window, sameRange)
		if !row.late.Empty() && !c.hit && !c.unknown {
			if lateBySeries == nil {
				lateBySeries = make(map[int]ownerLateMembership)
			}
			late := lateBySeries[i]
			late.observe(row.late, window)
			lateBySeries[i] = late
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	var rows []storage.Series
	add := func(ls labels.Labels) error {
		if err := accounting.addSeries(ls); err != nil {
			return err
		}
		if plan.labelsOnly {
			rows = append(rows, &storage.SeriesEntry{Lset: ls})
		} else {
			rows = append(rows, newHistoricalSeries(ls, nil, nil))
		}
		return nil
	}
	var unresolved []*ownerMembershipSeries
	clear(byKey)
	for i := range candidates {
		c := &candidates[i]
		if !c.unknown && lateBySeries[i].hit {
			c.hit = true
		}
		if member, known := c.membership(sameRange); !known {
			keyBuf = c.key.Bytes(keyBuf)
			byKey[string(keyBuf)] = len(unresolved)
			unresolved = append(unresolved, &ownerMembershipSeries{key: c.key})
		} else if member {
			if err := add(c.key); err != nil {
				return nil, err
			}
		}
	}
	if len(unresolved) != 0 {
		err := r.visitOwnerRows(ctx, blocks, plan, scan, func(row ownerMembershipRow) error {
			keyBuf = rowKey(row).Bytes(keyBuf)
			if i, ok := byKey[string(keyBuf)]; ok {
				unresolved[i].rows = append(unresolved[i].rows, row)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		if err := resolveOwnerMembership(ctx, plan, scan, sameRange, unresolved, add); err != nil {
			return nil, err
		}
	}
	slices.SortFunc(rows, func(a, b storage.Series) int { return labels.Compare(a.Labels(), b.Labels()) })
	return rows, nil
}

func (r *Reader) visitOwnerRows(ctx context.Context, blocks []sealedBlock, plan selectPlan, scan sourceWindow, visit func(ownerMembershipRow) error) error {
	partOrder := 0
	for _, block := range blocks {
		if block.manifest.Tenant != plan.tenant {
			continue
		}
		bounds := block.manifest.SourceBounds
		for i := range block.parts {
			part := &block.parts[i]
			if !scan.overlaps(bounds.MinTime, bounds.MaxTime-1) && len(part.late) == 0 {
				continue
			}
			err := part.visitQueryParts(ctx, plan, func(open *sealedPart) error {
				partOrder++
				bounds := &scan
				if len(part.late) != 0 {
					// The OOO head can connect samples across aligned ranges.
					bounds = nil
				}
				consume := func(ordinal int, row run, active *activeSelectGroup) error {
					late := part.late[ordinal]
					if bounds == nil {
						row = open.runAt(ordinal)
						if late.Empty() && !scan.overlaps(row.MinMS, row.MaxMS) {
							return nil
						}
					}
					return visit(ownerMembershipRow{
						part: open, run: row, ordinal: ordinal, partOrder: partOrder,
						late: late, index: part.membership, active: active,
					})
				}
				if hits, indexed := plan.activeSeals.rowsFor(part); indexed {
					for _, hit := range hits {
						if err := ctx.Err(); err != nil {
							return err
						}
						ordinal := int(hit.ordinal)
						row := open.runAt(ordinal)
						if bounds != nil && !bounds.overlaps(row.MinMS, row.MaxMS) {
							continue
						}
						if err := consume(ordinal, row, &plan.activeSeals.groups[hit.group]); err != nil {
							return err
						}
					}
					return nil
				}
				return open.visitMatchingRows(ctx, plan, bounds, r.caches, func(ordinal int, row run) error {
					return consume(ordinal, row, nil)
				})
			})
			if err != nil {
				return err
			}
		}
	}
	return nil
}

type ownerMembershipCandidate struct {
	key           labels.Labels
	before, after bool // Physical extrema used to rule out any spanning gap.
	left, right   bool // In-order chunk extrema in the queried aligned range.
	hit           bool // An actual sample timestamp falls inside the window.
	unknown       bool
	localOverlap  bool
	fragments     uint8
	shortSamples  uint8
}

func (s *ownerMembershipCandidate) observe(row ownerMembershipRow, window sourceWindow, sameRange bool) {
	if s.hit {
		return
	}
	minimum, maximum := row.run.MinMS, row.run.MaxMS
	s.before = s.before || minimum < window.start
	s.after = s.after || maximum > window.end
	s.hit = window.overlaps(minimum, minimum) || window.overlaps(maximum, maximum)
	if s.hit {
		return
	}
	var short byte
	var bounds []ownerChunkBounds
	if row.index != nil {
		short = row.index.short[row.ordinal]
		bounds = row.index.chunkBounds(row.ordinal)
	} else if row.part.live != nil && row.late.Empty() {
		short = ownerShortRow(len(row.part.live[row.ordinal]), row.run)
	}

	scalarLate := short&ownerScalarLate != 0
	short &^= ownerScalarLate
	if !row.late.Empty() && !scalarLate {
		s.unknown = true
		return
	}
	aligned := ownerChunkRangeStart(window.start)
	switch {
	case short != 0 && !scalarLate:
		s.observeChunk(window, sameRange, minimum, maximum)
		if sameRange && ownerChunkRangeStart(minimum) == aligned {
			s.addFragment(short)
		}
	case len(bounds) != 0:
		contributes := false
		for _, chunk := range bounds {
			s.observeChunk(window, sameRange, chunk.first, chunk.last)
			contributes = contributes || sameRange && ownerChunkRangeStart(chunk.first) == aligned
		}
		if contributes {
			if short == 0 {
				short = ownerSingleChunkSamples + 1
			}
			s.addFragment(short)
		}
	case !scalarLate:
		s.unknown = true
	}
}

func (s *ownerMembershipCandidate) addFragment(short byte) {
	s.shortSamples = min(s.shortSamples+short, ownerSingleChunkSamples+1)
	s.fragments = min(s.fragments+1, 2)
}

type ownerLateMembership struct {
	first, last int64
	count       uint8
	hit         bool
}

func (s *ownerLateMembership) observe(times prom.LateSamples, window sourceWindow) {
	for timestamp := range times.Timestamps() {
		if s.count == 0 {
			s.first, s.last = timestamp, timestamp
		} else {
			s.first, s.last = min(s.first, timestamp), max(s.last, timestamp)
		}
		s.hit = s.hit || window.overlaps(s.first, s.last)
		s.count = (s.count + 1) % ownerLateChunkSamples
	}
}

func (s *ownerMembershipCandidate) observeChunk(window sourceWindow, sameRange bool, first, last int64) {
	s.hit = s.hit || window.overlaps(first, first) || window.overlaps(last, last)
	if sameRange && ownerChunkRangeStart(first) == ownerChunkRangeStart(window.start) {
		s.left = s.left || first < window.start
		s.right = s.right || last > window.end
		s.localOverlap = s.localOverlap || window.overlaps(first, last)
	}
}

func (s *ownerMembershipCandidate) membership(sameRange bool) (member, known bool) {
	switch {
	case s.hit:
		return true, true
	case !s.before || !s.after:
		return false, true
	case s.unknown:
		return false, false
	case !sameRange:
		// In-order chunks cannot span an aligned boundary. For a window
		// crossing it, overlap requires a sample in the window itself.
		return false, true
	case s.fragments <= 1:
		return s.localOverlap, true
	case s.shortSamples <= ownerSingleChunkSamples:
		return s.left && s.right, true
	default:
		return false, false
	}
}

func resolveOwnerMembership(ctx context.Context, plan selectPlan, scan sourceWindow, sameRange bool,
	ambiguous []*ownerMembershipSeries, add func(labels.Labels) error,
) error {
	// Adjacent label keys also have adjacent rows in every owner part.
	// Resolve a bounded batch at a time in each part's on-disk order.
	slices.SortFunc(ambiguous, func(a, b *ownerMembershipSeries) int {
		return labels.Compare(a.key, b.key)
	})
	reader := ownerMembershipSamples{plan: plan}
	defer reader.cursor.close()
	var tasks []ownerMembershipTask
	work := make([]ownerMembershipWork, min(len(ambiguous), ownerMembershipBatchSize))
	for batch := range slices.Chunk(ambiguous, ownerMembershipBatchSize) {
		tasks = ownerMembershipTasks(tasks[:0], batch)
		for _, task := range tasks {
			if err := ctx.Err(); err != nil {
				return err
			}
			current := &work[task.series]
			if !current.found {
				if err := reader.collect(ctx, current, *task.row, scan, sameRange); err != nil {
					return err
				}
			}
		}
		for i, series := range batch {
			current := &work[i]
			member, err := current.overlaps(ctx, plan.window, sameRange)
			if err != nil {
				return err
			}
			if member {
				if err := add(series.key); err != nil {
					return err
				}
			}
			clear(current.inOrder)
			clear(current.late)
			*current = ownerMembershipWork{inOrder: current.inOrder[:0], late: current.late[:0]}
		}
	}
	return nil
}

func ownerChunkRangeStart(t int64) int64 {
	offset := t % ownerChunkRange
	if offset >= 0 {
		return t - offset
	}
	if t < math.MinInt64+ownerChunkRange+offset {
		return math.MinInt64
	}
	return t - offset - ownerChunkRange
}

func ownerChunkRangeEnd(t int64) int64 {
	start := ownerChunkRangeStart(t)
	if start > math.MaxInt64-ownerChunkRange {
		return math.MaxInt64
	}
	return start + ownerChunkRange - 1
}

func ownerMembershipTasks(tasks []ownerMembershipTask, batch []*ownerMembershipSeries) []ownerMembershipTask {
	for i, series := range batch {
		for j := range series.rows {
			tasks = append(tasks, ownerMembershipTask{row: &series.rows[j], series: i})
		}
	}
	slices.SortFunc(tasks, func(a, b ownerMembershipTask) int {
		if c := cmp.Compare(a.row.partOrder, b.row.partOrder); c != 0 {
			return c
		}
		return cmp.Compare(a.row.ordinal, b.row.ordinal)
	})
	return tasks
}

type ownerMembershipSamples struct {
	plan    selectPlan
	cursor  partFrameCursor
	scratch []byte
	source  sourceChunkReader
	run     sourceRun
	decoder sampleDecoder
	chunks  sourceChunkPlan
}

func (r *ownerMembershipSamples) collect(ctx context.Context, series *ownerMembershipWork, row ownerMembershipRow, scan sourceWindow, sameRange bool) error {
	window := r.plan.window
	if !r.plan.sourceChunks && !sameRange && row.late.Empty() && !window.overlaps(row.run.MinMS, row.run.MaxMS) {
		return nil
	}
	readWindow := scan
	for t := range row.late.Timestamps() {
		readWindow.start = min(readWindow.start, t)
		readWindow.end = max(readWindow.end, t)
	}
	points, err := r.read(ctx, row, readWindow)
	if err != nil {
		return err
	}
	if !r.plan.sourceChunks {
		at := sort.Search(len(points), func(i int) bool { return points[i].Timestamp >= window.start })
		if at != len(points) && points[at].Timestamp <= window.end {
			series.found = true
			return nil
		}
	}
	collectInOrder := sameRange || r.plan.sourceChunks
	var small [4]uint64
	var excluded []uint64
	if collectInOrder && !row.late.Empty() {
		excluded = ownerLateMask(small[:], len(points))
	}
	for t := range row.late.Timestamps() {
		at := sort.Search(len(points), func(i int) bool { return points[i].Timestamp >= t })
		if at == len(points) || points[at].Timestamp != t {
			return fmt.Errorf("late Prometheus sample %d is missing from its owner row", t)
		}
		series.late = append(series.late, points[at])
		if excluded != nil {
			markOwnerLate(excluded, points, at, t)
		}
	}
	if collectInOrder {
		if excluded == nil {
			series.inOrder = append(series.inOrder, scan.samples(points)...)
		} else {
			for i, point := range points {
				if scan.overlaps(point.Timestamp, point.Timestamp) && !ownerLateAt(excluded, i) {
					series.inOrder = append(series.inOrder, point)
				}
			}
		}
	}
	return nil
}

func (s *ownerMembershipWork) overlaps(ctx context.Context, window sourceWindow, sameRange bool) (bool, error) {
	if s.found {
		return true, nil
	}
	// A gap straddling a range boundary can only occur inside an OOO chunk.
	if sameRange {
		slices.SortStableFunc(s.inOrder, compareTypedTime)
		matches, err := ownerInOrderOverlaps(ctx, compactIntakeTyped(s.inOrder), window)
		if err != nil || matches {
			return matches, err
		}
	}
	for points := range slices.Chunk(s.late, ownerLateChunkSamples) {
		slices.SortStableFunc(points, compareTypedTime)
		run, err := typedSourceRun(compactIntakeTyped(points), 1)
		if err != nil {
			return false, err
		}
		if window.countChunks(run) != 0 {
			return true, nil
		}
	}
	return false, nil
}

func (r *ownerMembershipSamples) read(ctx context.Context, row ownerMembershipRow, window sourceWindow) ([]sample, error) {
	if row.part.live != nil {
		if row.part.liveTyped != nil && len(row.part.liveTyped[row.ordinal].chunks) != 0 {
			return r.decoder.decode(ctx, row.part.liveTyped[row.ordinal])
		}
		clear(r.decoder.samples)
		r.decoder.samples = r.decoder.samples[:0]
		for _, point := range row.part.live[row.ordinal] {
			r.decoder.samples = append(r.decoder.samples, sample{Timestamp: point.Timestamp, Value: point.Value})
		}
		return r.decoder.samples, nil
	}
	if r.cursor.part != row.part {
		r.cursor.close()
		r.cursor = partFrameCursor{ctx: ctx, part: row.part, admission: r.plan.frameAdmission}

	}
	payload, err := r.cursor.runBytes(row.run, &r.scratch)
	if err != nil {
		return nil, err
	}
	r.chunks.window = window
	if err := decodeSealedSourceRun(payload, row.part, row.run, &r.source, &r.run, false, &r.chunks); err != nil {
		return nil, err
	}
	return r.chunks.decode(ctx, &r.source, &r.decoder, &r.run)
}
