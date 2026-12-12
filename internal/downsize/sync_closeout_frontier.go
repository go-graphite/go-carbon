package downsize

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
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
	offset       int64
	donor        syncProof
	saved        syncProof
	changedSaved bool
}

type closeoutPass struct {
	donorNames, targetOnly, copied  int64
	tokens, accepted                int64
	reused, changed, noSaved        int64
	unknown, quarantine, resumeOnly int64
	ordinarySeen                    int64
	unknownErr                      error
	sample                          []closeoutDelta
}

func (p closeoutPass) namedRechecks() int64 {
	return p.changed + p.noSaved + p.quarantine + p.resumeOnly
}

type closeoutStampBatch struct {
	rows        []closeoutName
	stamps      []syncProof
	donorStamps []syncProof
	donorTokens []string
	err         error
}

// All token workers are bounded by --streams. Completed batches are consumed
// in catalog order, so the compact frontier is sequential and deterministic.
func scanCloseoutStamps(ctx context.Context, o syncOptions, b syncReadyBackend, in closeoutInputs, args syncCloseoutOptions, stage *closeoutStage) (pass closeoutPass, err error) {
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

	s := &syncer{o: o, b: b, frontier: &in.frontier}
	read := newCloseoutFrontierReader(frontier, 32)
	sampleLimit := min(args.pilotRechecks, args.maxRecheck)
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
			_, quarantine := in.recheck[row.name]
			if !quarantine {
				pass.ordinarySeen++
			}
			stamp, donor := batch.stamps[i], closeoutDonorToken(batch.donorTokens[i])
			if donor == (syncProof{}) {
				pass.unknown++
				if pass.unknownErr == nil {
					pass.unknownErr = fmt.Errorf("%w: unknown mutation fence for %q on donor at parent ordinal %d (missing or expired proof evidence)", ErrSyncNotReady, row.name, row.ordinal)
				}
				if args.pilot == 0 {
					return pass.unknownErr
				}
				continue
			}
			pass.tokens++
			if err := in.donorStamps.check(row.name, batch.donorStamps[i]); err != nil {
				return err
			}
			var saved [32]byte
			if err := read.readAt(saved[:], row.ordinal*32); err != nil {
				return fmt.Errorf("%w: read stamp for %q at parent ordinal %d: %v", ErrSyncNotReady, row.name, row.ordinal, err)
			}
			record := in.frontier.record(row.name, stamp)
			noSaved := saved == ([32]byte{})
			if !noSaved && saved != record {
				var old syncProof
				copy(old[:], saved[:16])
				if saved != in.frontier.record(row.name, old) {
					return fmt.Errorf("%w: invalid saved stamp for %q at parent ordinal %d", ErrSyncNotReady, row.name, row.ordinal)
				}
			}
			delta := closeoutDelta{
				closeoutName: row, offset: checked * closeoutRecordBytes, donor: donor,
				changedSaved: !noSaved && saved != record,
			}
			copy(delta.saved[:], saved[:len(delta.saved)])
			var prior closeoutResult
			if stage != nil {
				var readErr error
				prior, readErr = stage.priorResult(delta)
				if readErr != nil {
					return readErr
				}
			}
			recheck := quarantine || noSaved || delta.changedSaved || prior.donor != (syncProof{})
			switch {
			case quarantine:
				pass.quarantine++
			case noSaved:
				pass.noSaved++
			case delta.changedSaved:
				pass.changed++
			case recheck:
				pass.resumeOnly++
			default:
				pass.reused++
			}
			required := int64(len(in.recheck)) + pass.changed + pass.noSaved + pass.resumeOnly
			if args.pilot == 0 && required > int64(args.maxRecheck) {
				return fmt.Errorf("%w: named mutation delta at %q exceeds --max-recheck-names=%d (%d required so far)", ErrSyncNotReady, row.name, args.maxRecheck, required)
			}
			if stage != nil {
				if err := stage.write(delta, record, recheck, prior); err != nil {
					return err
				}
			} else if recheck && sampleLimit > 0 {
				switch {
				case len(pass.sample) < sampleLimit:
					pass.sample = append(pass.sample, delta)
				case noSaved && !quarantine && pass.noSaved == 1:
					// Include missing-stamp evidence even when a changed-stamp
					// prefix by itself would fill the pilot.
					pass.sample[len(pass.sample)-1] = delta
				}
			}
			checked++
		}
		if checked%100000 < int64(len(batch.rows)) {
			event("sync_closeout_progress", map[string]any{
				"token_names": checked, "reused": pass.reused, "named_rechecks": pass.namedRechecks(),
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
			var donorStamps []syncProof
			var read syncStampRead
			stamps, err := closeoutStamps(ctx, s, closeoutNames(rows), &donorStamps, &read)
			var donorTokens []string
			if err == nil {
				donorTokens = read.tokens[1]
			}
			result <- closeoutStampBatch{rows, stamps, donorStamps, donorTokens, err}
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

func closeoutStamps(ctx context.Context, s *syncer, names []string, donors *[]syncProof, read *syncStampRead) ([]syncProof, error) {
	stamps, bounded, err := s.proofStampsMetadata(ctx, names, donors, nil, read)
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

func newCloseoutFrontierReader(f *os.File, recordBytes int) closeoutFrontierReader {
	return closeoutFrontierReader{file: f, buf: make([]byte, (1<<20)/recordBytes*recordBytes), start: -1}
}

func (r *closeoutFrontierReader) readAt(record []byte, offset int64) error {
	span := int64(len(r.buf))
	start := offset / span * span
	if start != r.start {
		n, err := r.file.ReadAt(r.buf, start)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		r.n = n
		r.start = start
	}
	local := offset - r.start
	if local+int64(len(record)) > int64(r.n) {
		return io.ErrUnexpectedEOF
	}
	copy(record, r.buf[local:local+int64(len(record))])
	return nil
}

func writeCloseoutRecord(w io.Writer, ordinal int64, stamp [32]byte) error {
	var record [closeoutRecordBytes]byte
	binary.LittleEndian.PutUint64(record[:8], uint64(ordinal))
	copy(record[8:], stamp[:])
	_, err := w.Write(record[:])
	return err
}

func closeoutRecheckProblems(row syncRow) []string {
	var problems []string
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
		if issue.Reason != "absent_all_sources" && issue.Reason != "expected_absent_target_expiration" {
			problems = append(problems, fmt.Sprintf("%q: %s", issue.Name, issue.Reason))
		}
	}
	for _, issue := range row.DonorSteps {
		problems = append(problems, fmt.Sprintf("%q: %s", issue.Name, issue.Reason))
	}
	return problems
}
