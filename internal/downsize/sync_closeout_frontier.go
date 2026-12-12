package downsize

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
)

const closeoutRecordBytes = 40

type closeoutName struct {
	name    string
	ordinal int64
}

type closeoutDelta struct {
	closeoutName
	offset int64
}

type closeoutPass struct {
	donorNames, targetOnly, copied int64
	tokens, reused, accepted       int64
	deltas                         []closeoutDelta
}

func (p closeoutPass) deltaNames() []string {
	var names []string
	for _, d := range p.deltas {
		names = append(names, d.name)
	}
	return names
}

type closeoutStampBatch struct {
	rows   []closeoutName
	stamps []syncProof
	err    error
}

// All token workers are bounded by --streams. Completed batches are consumed
// in catalog order, so the compact frontier is sequential and deterministic.
func scanCloseoutStamps(ctx context.Context, o syncOptions, b syncReadyBackend, in closeoutInputs, args syncCloseoutOptions, out *os.File) (pass closeoutPass, err error) {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	catalog, scanner, err := openLines(filepath.Join(o.state, "union.tsv"))
	if err != nil {
		return pass, err
	}
	defer catalog.Close()
	frontier, err := os.Open(filepath.Join(o.state, "verification-frontier.bin"))
	if err != nil {
		return pass, err
	}
	defer frontier.Close()

	var buffer *bufio.Writer
	if out != nil {
		buffer = bufio.NewWriterSize(out, 1<<20)
	}
	s := &syncer{o: o, b: b, frontier: &in.frontier}
	read := closeoutFrontierReader{file: frontier, buf: make([]byte, 1<<20), start: -1}
	limit := len(in.recheck)
	var checked, requested int64
	consume := func(result <-chan closeoutStampBatch) error {
		var batch closeoutStampBatch
		select {
		case batch = <-result:
		case <-ctx.Done():
			return ctx.Err()
		}
		if batch.err != nil {
			return fmt.Errorf("%w: mutation proofs starting at %q: %v", ErrSyncNotReady, batch.rows[0].name, batch.err)
		}
		for i, row := range batch.rows {
			stamp := batch.stamps[i]
			if stamp == (syncProof{}) {
				return fmt.Errorf("%w: unknown mutation fence for %q at parent ordinal %d (missing or expired proof evidence)", ErrSyncNotReady, row.name, row.ordinal)
			}
			pass.tokens++
			saved, err := read.record(row.ordinal)
			if err != nil {
				return fmt.Errorf("%w: read stamp for %q at parent ordinal %d: %v", ErrSyncNotReady, row.name, row.ordinal, err)
			}
			_, quarantine := in.recheck[row.name]
			var old syncProof
			copy(old[:], saved[:16])
			if saved != in.frontier.record(row.name, old) || old == (syncProof{}) && !quarantine {
				return fmt.Errorf("%w: unknown saved stamp for %q at parent ordinal %d", ErrSyncNotReady, row.name, row.ordinal)
			}
			record := in.frontier.record(row.name, stamp)
			if quarantine || saved != record {
				if !quarantine {
					limit++
					if limit > args.maxRecheck {
						return fmt.Errorf("%w: named mutation delta at %q exceeds --max-recheck-names=%d (%d required so far)", ErrSyncNotReady, row.name, args.maxRecheck, limit)
					}
				}
				pass.deltas = append(pass.deltas, closeoutDelta{row, checked * closeoutRecordBytes})
				// A temporary placeholder can only be published after its named
				// point check and fresh before/after token fence both succeed.
				clear(record[:])
			} else {
				pass.reused++
			}
			if buffer != nil {
				if err := writeCloseoutRecord(buffer, row.ordinal, record); err != nil {
					return err
				}
			}
			checked++
		}
		if checked%100000 < int64(len(batch.rows)) {
			event("sync_closeout_progress", map[string]any{
				"token_names": checked, "reused": pass.reused, "named_rechecks": len(pass.deltas),
			})
		}
		return nil
	}

	pending := make([]chan closeoutStampBatch, o.verifyConcurrency())
	next := 0
	submit := func(rows []closeoutName) error {
		if prior := pending[next]; prior != nil {
			if err := consume(prior); err != nil {
				return err
			}
		}
		result := make(chan closeoutStampBatch, 1)
		pending[next] = result
		next = (next + 1) % len(pending)
		workers.Go(func() {
			stamps, err := closeoutStamps(ctx, s, closeoutNames(rows))
			result <- closeoutStampBatch{rows, stamps, err}
		})
		return nil
	}

	var rows []closeoutName
	var ordinal int64
	previous := ""
	for (args.pilot == 0 || pass.donorNames < int64(args.pilot)) && scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return pass, err
		}
		line := scanner.Text()
		name, flags, _ := strings.Cut(line, "\t")
		mask, onTarget, hasTarget := strings.Cut(flags, "\t")
		if name <= previous || !hasTarget || (onTarget != "0" && onTarget != "1") ||
			(mask != "1" && (mask != "0" || onTarget != "1")) {
			return pass, fmt.Errorf("%w: invalid frozen union row at ordinal %d", ErrSyncNotReady, ordinal)
		}
		row := closeoutName{name, ordinal}
		previous = name
		ordinal++
		if mask == "0" {
			pass.targetOnly++
			continue
		}
		pass.donorNames++
		if onTarget == "0" {
			pass.copied++
		}
		if _, ok := in.accept[name]; ok {
			pass.accepted++
			continue
		}
		if _, ok := in.recheck[name]; ok {
			requested++
		}
		rows = append(rows, row)
		if len(rows) == o.batch {
			if err := submit(rows); err != nil {
				return pass, err
			}
			rows = nil
		}
	}
	if err := scanner.Err(); err != nil {
		return pass, err
	}
	if len(rows) != 0 {
		if err := submit(rows); err != nil {
			return pass, err
		}
	}
	for i := range pending {
		if result := pending[(next+i)%len(pending)]; result != nil {
			if err := consume(result); err != nil {
				return pass, err
			}
		}
	}
	if args.pilot == 0 {
		want := in.position.Summary
		if ordinal != int64(want.Discovered) || pass.targetOnly != int64(want.OnTarget-want.Both) || pass.copied != int64(want.Copied) ||
			pass.accepted != int64(len(in.accept)) || requested != int64(len(in.recheck)) || checked != pass.donorNames-pass.accepted {
			return pass, fmt.Errorf("%w: frozen catalog counts or named quarantine do not match the parent verification receipt", ErrSyncNotReady)
		}
		if err := buffer.Flush(); err != nil {
			return pass, err
		}
	}
	return pass, ctx.Err()
}

func closeoutNames(rows []closeoutName) []string {
	names := make([]string, len(rows))
	for i, row := range rows {
		names[i] = row.name
	}
	return names
}

func closeoutStamps(ctx context.Context, s *syncer, names []string) ([]syncProof, error) {
	stamps, bounded, err := s.proofStampsVersion(ctx, names)
	if err != nil {
		return nil, err
	}
	if !bounded || len(stamps) != len(names) {
		return nil, errors.New("bounded mutation proof unavailable")
	}
	return stamps, nil
}

type closeoutFrontierReader struct {
	file  *os.File
	buf   []byte
	start int64
	n     int
}

func (r *closeoutFrontierReader) record(ordinal int64) (record [32]byte, err error) {
	offset := ordinal * int64(len(record))
	span := int64(len(r.buf))
	start := offset / span * span
	if start != r.start {
		r.n, err = r.file.ReadAt(r.buf, start)
		if err != nil && !errors.Is(err, io.EOF) {
			return record, err
		}
		r.start = start
	}
	local := offset - r.start
	if local+int64(len(record)) > int64(r.n) {
		return record, io.ErrUnexpectedEOF
	}
	copy(record[:], r.buf[local:local+int64(len(record))])
	return record, nil
}

func writeCloseoutRecord(w io.Writer, ordinal int64, stamp [32]byte) error {
	var record [closeoutRecordBytes]byte
	binary.LittleEndian.PutUint64(record[:8], uint64(ordinal))
	copy(record[8:], stamp[:])
	_, err := w.Write(record[:])
	return err
}

// Use the original verifier and fixed horizon. A bounded before/after stamp
// brackets the point reads. New registrations alone never authorize a seal.
func verifyCloseoutDeltas(ctx context.Context, o syncOptions, b syncReadyBackend, frontier syncFrontier, deltas []closeoutDelta, out *os.File) error {
	o.noCopy = true
	s := &syncer{o: o, b: b, frontier: &frontier}
	for part := range slices.Chunk(deltas, o.batch) {
		names := make([]string, len(part))
		for i, d := range part {
			names[i] = d.name
			s.masks.Store(d.name, uint64(1))
		}
		before, err := closeoutStamps(ctx, s, names)
		if err != nil {
			return fmt.Errorf("%w: before named recheck starting at %q: %v", ErrSyncNotReady, names[0], err)
		}
		for i, n := range names {
			if before[i] == (syncProof{}) {
				return fmt.Errorf("%w: unknown mutation fence before named recheck of %q", ErrSyncNotReady, n)
			}
		}
		policies := readReadyPolicyBatch(ctx, o, b, names)
		if policies.err != nil {
			return fmt.Errorf("%w: policy recheck starting at %q: %v", ErrSyncNotReady, names[0], policies.err)
		}
		for _, name := range names {
			target, onTarget := policies.target[name]
			donor, onDonor := policies.sources[0][name]
			if !onTarget || !onDonor || !readyPoliciesEqual(donor, target) {
				return fmt.Errorf("%w: policy recheck lacks matching target and donor policy for %q", ErrSyncNotReady, name)
			}
		}
		row, err := s.verifyBatch(ctx, 1, names)
		if err != nil {
			return fmt.Errorf("%w: named recheck starting at %q: %v", ErrSyncNotReady, names[0], err)
		}
		if problems := closeoutRecheckProblems(row); len(problems) != 0 {
			return fmt.Errorf("%w: named recheck has unresolved evidence: %s", ErrSyncNotReady, strings.Join(problems, ", "))
		}
		after, err := closeoutStamps(ctx, s, names)
		if err != nil {
			return fmt.Errorf("%w: after named recheck starting at %q: %v", ErrSyncNotReady, names[0], err)
		}
		for i, d := range part {
			if after[i] == (syncProof{}) || after[i] != before[i] {
				return fmt.Errorf("%w: mutation fence changed or expired during named recheck of %q", ErrSyncNotReady, d.name)
			}
			if err := writeCloseoutRecord(io.NewOffsetWriter(out, d.offset), d.ordinal, frontier.record(d.name, after[i])); err != nil {
				return err
			}
		}
	}
	return nil
}

func closeoutRecheckProblems(row syncRow) []string {
	var problems []string
	for _, hole := range row.Holes {
		problems = append(problems, fmt.Sprintf("%q: %d missing points in %s", hole.Name, hole.Points, hole.Window))
	}
	for _, issue := range row.Skipped {
		problems = append(problems, fmt.Sprintf("%q: %s", issue.Name, issue.Reason))
	}
	for _, name := range row.Unindexed {
		problems = append(problems, fmt.Sprintf("%q: unindexed", name))
	}
	for _, name := range row.Short {
		problems = append(problems, fmt.Sprintf("%q: short-retention exclusion", name))
	}
	for _, issue := range row.Resolved {
		problems = append(problems, fmt.Sprintf("%q: %s", issue.Name, issue.Reason))
	}
	for _, issue := range row.DonorSteps {
		problems = append(problems, fmt.Sprintf("%q: %s", issue.Name, issue.Reason))
	}
	return problems
}
