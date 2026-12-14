package downsize

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	closeoutCheckpointFile = "closeout-checkpoint.bin"
	closeoutProgressFile   = "closeout-recheck-progress.bin"
	closeoutEvidenceFile   = "closeout-recheck-evidence.bin"
	closeoutRechecksFile   = "closeout-rechecks.tsv"
	closeoutInlineRechecks = 1000
	// Indexed by parent ordinal so dense recheck batches can be replayed even
	// when later writes change the set of names selected by the token pass.
	closeoutResultBytes = 120
)

type closeoutResult struct {
	donor                     syncProof
	targetBefore, targetAfter [sha256.Size]byte
	missing                   int64
	observed                  int64
	resolution                closeoutResolution
	changedSaved              bool
	resumed                   bool
	evidenceAt                uint32 // index of first read plus one
	evidenceCount             uint16
	evidence                  []byte // populated for a newly completed proof-free recheck
}

func (r closeoutResult) complete() bool { return r.donor != (syncProof{}) }

func (r closeoutResult) unknownProof() bool { return r.evidenceAt != 0 || len(r.evidence) != 0 }

type closeoutReplay struct {
	result closeoutResult
	reads  []closeoutReadEvidence
}

type closeoutResolution byte

const (
	closeoutCompared closeoutResolution = iota
	closeoutAbsentAll
	closeoutExpiredTarget
)

func (r closeoutResult) verdict() string {
	if r.missing > 0 {
		return "missing_donor_points"
	}
	switch r.resolution {
	case closeoutAbsentAll:
		return "absent_all_sources"
	case closeoutExpiredTarget:
		return "expected_absent_target_expiration"
	default:
		return "covered"
	}
}

type closeoutStage struct {
	frontier, plan, progress *os.File
	frontierWrite, planWrite *bufio.Writer
	planRead                 *bufio.Scanner
	checkpointPath           string
	manifestSHA              string
	scope                    *syncFrontier
	progressRead             closeoutFrontierReader
	priorProgress            bool
	evidence                 *os.File
	nextEvidence             int64
	syncedEvidence           int64
	resumed                  int64
	inlineNames              []string
	results                  closeoutRecheckSummary
}

func openCloseoutStage(output, manifestSHA string, manifest closeoutManifest, scope *syncFrontier, maxMissing int) (*closeoutStage, error) {
	s := &closeoutStage{
		checkpointPath: filepath.Join(output, closeoutCheckpointFile), scope: scope, manifestSHA: manifestSHA,
		results: closeoutRecheckSummary{maxMissing: maxMissing},
	}
	var err error
	s.progress, err = os.OpenFile(filepath.Join(output, closeoutProgressFile), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	info, err := s.progress.Stat()
	if err != nil || info.Size() > manifest.CatalogRows*closeoutResultBytes {
		s.close()
		return nil, errors.Join(err, errors.New("invalid closeout recheck progress extent"))
	}
	s.priorProgress = info.Size() > 0
	if s.priorProgress {
		s.progressRead = newCloseoutFrontierReader(s.progress, closeoutResultBytes)
	}
	s.evidence, err = os.OpenFile(filepath.Join(output, closeoutEvidenceFile), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		s.close()
		return nil, err
	}
	info, err = s.evidence.Stat()
	if err != nil {
		s.close()
		return nil, err
	}
	s.nextEvidence = (info.Size() + closeoutEvidenceBytes - 1) / closeoutEvidenceBytes
	s.syncedEvidence = s.nextEvidence
	s.frontier, err = os.CreateTemp(output, ".closeout-frontier-*")
	if err != nil {
		s.close()
		return nil, err
	}
	s.plan, err = os.CreateTemp(output, ".closeout-rechecks-*")
	if err != nil {
		s.close()
		return nil, err
	}
	s.frontierWrite = bufio.NewWriterSize(s.frontier, 1<<20)
	s.planWrite = bufio.NewWriterSize(s.plan, 1<<20)
	return s, nil
}

func (s *closeoutStage) close() {
	if s.progress != nil {
		s.progress.Close()
	}
	if s.evidence != nil {
		s.evidence.Close()
	}
	for _, file := range []*os.File{s.frontier, s.plan} {
		if file != nil {
			file.Close()
			os.Remove(file.Name())
		}
	}
}

func (s *closeoutStage) priorResult(delta closeoutDelta) (closeoutResult, error) {
	if !s.priorProgress {
		return closeoutResult{}, nil
	}
	result, err := readCloseoutResult(&s.progressRead, delta.ordinal, s.manifestSHA)
	if err != nil {
		return result, err
	}
	if result.complete() && !result.unknownProof() && delta.donor != (syncProof{}) && result.donor != delta.donor {
		return result, fmt.Errorf("%w: donor stamp changed since completed named recheck of %q", ErrSyncNotReady, delta.name)
	}
	return result, nil
}

func (s *closeoutStage) write(delta closeoutDelta, record [32]byte, recheck bool, prior closeoutResult) error {
	if recheck {
		resumed := prior.complete() && !prior.unknownProof() && delta.donor != (syncProof{})
		// The parent clean stamp includes the target. Named rechecks record the
		// stable donor stamp instead, with directional evidence in the audit.
		clear(record[:])
		if resumed {
			s.resumed++
			if err := s.results.add(delta.name, prior); err != nil {
				return err
			}
			if prior.missing == 0 {
				record = s.scope.record(delta.name, prior.donor)
			}
		}
		if len(s.inlineNames) < closeoutInlineRechecks {
			s.inlineNames = append(s.inlineNames, delta.name)
		}
		if _, err := fmt.Fprintf(s.planWrite, "%d\t%d\t%t\t%x\t%x\t%t\t%s\n", delta.ordinal, delta.offset, resumed, delta.donor, delta.saved, delta.changedSaved, delta.name); err != nil {
			return err
		}
	}
	return writeCloseoutRecord(s.frontierWrite, delta.ordinal, record)
}

func (s *closeoutStage) checkpoint() error {
	if err := s.planWrite.Flush(); err != nil {
		return err
	}
	if err := s.rewindPlan(); err != nil {
		return err
	}
	if err := s.frontierWrite.Flush(); err != nil {
		return err
	}
	if err := s.frontier.Sync(); err != nil {
		return err
	}
	if err := os.Rename(s.frontier.Name(), s.checkpointPath); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(s.checkpointPath))
}

func (s *closeoutStage) rewindPlan() error {
	if _, err := s.plan.Seek(0, io.SeekStart); err != nil {
		return err
	}
	s.planRead = bufio.NewScanner(s.plan)
	s.planRead.Buffer(make([]byte, 256<<10), (1<<20)+256)
	return nil
}

func (s *closeoutStage) nextPlanned() (delta closeoutDelta, resumed, ok bool, err error) {
	if !s.planRead.Scan() {
		return delta, false, false, s.planRead.Err()
	}
	fields := strings.SplitN(s.planRead.Text(), "\t", 7)
	if len(fields) != 7 {
		return delta, false, false, errors.New("invalid closeout recheck plan")
	}
	delta.ordinal, err = strconv.ParseInt(fields[0], 10, 64)
	offset, offsetErr := strconv.ParseInt(fields[1], 10, 64)
	n, donorErr := hex.Decode(delta.donor[:], []byte(fields[3]))
	savedN, savedErr := hex.Decode(delta.saved[:], []byte(fields[4]))
	changed, changedErr := strconv.ParseBool(fields[5])
	resumed, resumedErr := strconv.ParseBool(fields[2])
	if err != nil || offsetErr != nil || donorErr != nil || savedErr != nil || changedErr != nil || resumedErr != nil ||
		delta.ordinal < 0 || offset < 0 || offset%closeoutRecordBytes != 0 || n != len(delta.donor) ||
		savedN != len(delta.saved) || fields[6] == "" {
		return delta, false, false, errors.New("invalid closeout recheck plan")
	}
	delta.offset, delta.changedSaved, delta.name = offset, changed, fields[6]
	return delta, resumed, true, nil
}

func (s *closeoutStage) nextDelta() (closeoutDelta, bool, error) {
	for {
		delta, resumed, ok, err := s.nextPlanned()
		if err != nil || !ok {
			return delta, ok, err
		}
		if resumed {
			continue
		}
		if delta.donor == (syncProof{}) && s.priorProgress {
			delta.replay, err = s.priorEvidence(delta)
		}
		return delta, true, err
	}
}

func (s *closeoutStage) priorEvidence(delta closeoutDelta) (*closeoutReplay, error) {
	prior, err := s.priorResult(delta)
	if err != nil || !prior.unknownProof() {
		return nil, err
	}
	data := make([]byte, int(prior.evidenceCount)*closeoutEvidenceBytes)
	if _, err := s.evidence.ReadAt(data, (int64(prior.evidenceAt)-1)*closeoutEvidenceBytes); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, nil // evidence was not persisted before interruption
		}
		return nil, err
	}
	if closeoutEvidenceStamp(data) != prior.donor {
		return nil, nil // incomplete checkpoint entry, prove it afresh
	}
	return &closeoutReplay{result: prior, reads: decodeCloseoutEvidence(data)}, nil
}

func (s *closeoutStage) syncResults() error {
	if s.nextEvidence != s.syncedEvidence {
		if err := s.evidence.Sync(); err != nil {
			return err
		}
		s.syncedEvidence = s.nextEvidence
	}
	return s.progress.Sync()
}

func closeoutResultSeal(record []byte, ordinal int64, manifestSHA string) [sha256.Size]byte {
	// Bind the record to its position and inputs, including the target.
	const payload = closeoutResultBytes - 16
	sealed := [payload + 8 + 2*sha256.Size]byte{}
	copy(sealed[:], record[:payload])
	binary.LittleEndian.PutUint64(sealed[payload:], uint64(ordinal))
	copy(sealed[payload+8:], manifestSHA)
	return sha256.Sum256(sealed[:])
}

func (s *closeoutStage) writeResult(ordinal int64, result closeoutResult) error {
	if len(result.evidence) != 0 {
		count := len(result.evidence) / closeoutEvidenceBytes
		if s.nextEvidence >= int64(^uint32(0)) || count > int(^uint16(0)) {
			return errors.New("closeout donor comparison evidence exceeds checkpoint capacity")
		}
		if _, err := s.evidence.WriteAt(result.evidence, s.nextEvidence*closeoutEvidenceBytes); err != nil {
			return err
		}
		result.evidenceAt = uint32(s.nextEvidence + 1)
		result.evidenceCount = uint16(count)
		s.nextEvidence += int64(count)
	}
	var record [closeoutResultBytes]byte
	copy(record[:16], result.donor[:])
	copy(record[16:48], result.targetBefore[:])
	copy(record[48:80], result.targetAfter[:])
	binary.LittleEndian.PutUint64(record[80:88], uint64(result.missing))
	record[88] = byte(result.resolution)
	if result.resumed {
		record[88] |= 0x80
	}
	if result.changedSaved {
		record[89] = 1
	}
	binary.LittleEndian.PutUint64(record[90:98], uint64(result.observed))
	binary.LittleEndian.PutUint32(record[98:102], result.evidenceAt)
	binary.LittleEndian.PutUint16(record[102:104], result.evidenceCount)
	seal := closeoutResultSeal(record[:], ordinal, s.manifestSHA)
	copy(record[closeoutResultBytes-16:], seal[:16])
	_, err := s.progress.WriteAt(record[:], ordinal*closeoutResultBytes)
	return err
}

func readCloseoutResult(read *closeoutFrontierReader, ordinal int64, manifestSHA string) (result closeoutResult, err error) {
	var record [closeoutResultBytes]byte
	if err := read.readAt(record[:], ordinal*closeoutResultBytes); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return result, nil
		}
		return result, err
	}
	copy(result.donor[:], record[:16])
	if result.donor == (syncProof{}) {
		return result, nil
	}
	seal := closeoutResultSeal(record[:], ordinal, manifestSHA)
	if !bytes.Equal(record[closeoutResultBytes-16:], seal[:16]) {
		return closeoutResult{}, nil
	}
	copy(result.targetBefore[:], record[16:48])
	copy(result.targetAfter[:], record[48:80])
	result.missing = int64(binary.LittleEndian.Uint64(record[80:88]))
	result.resolution = closeoutResolution(record[88] & 0x7f)
	result.resumed = record[88]&0x80 != 0
	result.changedSaved = record[89] == 1
	result.observed = int64(binary.LittleEndian.Uint64(record[90:98]))
	result.evidenceAt = binary.LittleEndian.Uint32(record[98:102])
	result.evidenceCount = binary.LittleEndian.Uint16(record[102:104])
	if (result.evidenceAt == 0) != (result.evidenceCount == 0) {
		return closeoutResult{}, nil
	}
	return result, nil
}

func (s *closeoutStage) writeAudit(ctx context.Context, file *os.File) error {
	if err := s.rewindPlan(); err != nil {
		return err
	}
	read := newCloseoutFrontierReader(s.progress, closeoutResultBytes)
	out := bufio.NewWriterSize(file, 1<<20)
	if _, err := out.WriteString("ordinal\tname\tdonor_stamp\ttarget_before\ttarget_after\tchanged_saved_stamp\tresumed\tresult\tmissing_points\tobserved_unix\tunknown_proof_rechecks\n"); err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		delta, resumed, ok, err := s.nextPlanned()
		if err != nil {
			return err
		}
		if !ok {
			return out.Flush()
		}
		result, err := readCloseoutResult(&read, delta.ordinal, s.manifestSHA)
		if err != nil {
			return err
		}
		unknown := delta.donor == (syncProof{})
		if !result.complete() || result.unknownProof() != unknown || (!unknown && result.donor != delta.donor) {
			return fmt.Errorf("missing or changed completed recheck of %q", delta.name)
		}
		donor := "-"
		if !unknown {
			donor = hex.EncodeToString(result.donor[:])
		}
		if _, err := fmt.Fprintf(out, "%d\t%s\t%s\t%s\t%s\t%t\t%t\t%s\t%d\t%d\t%t\n", delta.ordinal, delta.name, donor,
			closeoutTokenText(result.targetBefore), closeoutTokenText(result.targetAfter), result.changedSaved,
			resumed || result.resumed, result.verdict(), result.missing, result.observed, unknown); err != nil {
			return err
		}
	}
}

func closeoutTokenText(token [sha256.Size]byte) string {
	if token == ([sha256.Size]byte{}) {
		return "-"
	}
	return hex.EncodeToString(token[:])
}
