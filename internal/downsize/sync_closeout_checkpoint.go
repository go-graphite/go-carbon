package downsize

import (
	"bufio"
	"bytes"
	"encoding/binary"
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
	closeoutRechecksFile   = "closeout-rechecks.tsv"
	closeoutInlineRechecks = 1000
)

type closeoutStage struct {
	frontier, plan           *os.File
	frontierWrite, planWrite *bufio.Writer
	planRead                 *bufio.Scanner
	checkpointPath           string
	prior                    closeoutFrontierReader
	resumed                  int64
	inlineNames              []string
}

func openCloseoutStage(output string, manifest closeoutManifest) (*closeoutStage, error) {
	s := &closeoutStage{checkpointPath: filepath.Join(output, closeoutCheckpointFile)}
	prior, err := os.Open(s.checkpointPath)
	if errors.Is(err, os.ErrNotExist) {
		// The frontier can already be in place if publication stopped just
		// before writing READY. The manifest still binds it to these inputs.
		prior, err = os.Open(filepath.Join(output, closeoutFrontierFile))
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if prior != nil {
		s.prior = newCloseoutFrontierReader(prior, closeoutRecordBytes)
		info, err := prior.Stat()
		if err != nil {
			s.close()
			return nil, err
		}
		if info.Size()%closeoutRecordBytes != 0 || info.Size()/closeoutRecordBytes > manifest.CatalogRows {
			s.close()
			return nil, errors.New("invalid closeout checkpoint extent")
		}
	}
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
	if s.prior.file != nil {
		s.prior.file.Close()
	}
	for _, file := range []*os.File{s.frontier, s.plan} {
		if file != nil {
			file.Close()
			os.Remove(file.Name())
		}
	}
}

func (s *closeoutStage) write(delta closeoutDelta, record [32]byte, recheck bool) error {
	if recheck {
		resumed := false
		if s.prior.file != nil {
			var prior [closeoutRecordBytes]byte
			switch err := s.prior.readAt(prior[:], delta.offset); {
			case err == nil:
				resumed = binary.LittleEndian.Uint64(prior[:8]) == uint64(delta.ordinal) && bytes.Equal(prior[8:], record[:])
			case !errors.Is(err, io.ErrUnexpectedEOF):
				return err
			}
		}
		if resumed {
			s.resumed++
		} else {
			// A zero record is a placeholder for a pending named recheck.
			clear(record[:])
		}
		if len(s.inlineNames) < closeoutInlineRechecks {
			s.inlineNames = append(s.inlineNames, delta.name)
		}
		// Keep the full sorted audit on disk. A small inline list preserves
		// the READY report format without a catalog-sized JSON allocation.
		if _, err := fmt.Fprintf(s.planWrite, "%d\t%d\t%t\t%s\n", delta.ordinal, delta.offset, resumed, delta.name); err != nil {
			return err
		}
	}
	return writeCloseoutRecord(s.frontierWrite, delta.ordinal, record)
}

func (s *closeoutStage) checkpoint() error {
	if err := s.planWrite.Flush(); err != nil {
		return err
	}
	if _, err := s.plan.Seek(0, io.SeekStart); err != nil {
		return err
	}
	s.planRead = bufio.NewScanner(s.plan)
	s.planRead.Buffer(make([]byte, 256<<10), (1<<20)+128)
	if err := s.frontierWrite.Flush(); err != nil {
		return err
	}
	if err := s.frontier.Sync(); err != nil {
		return err
	}
	if s.prior.file != nil {
		if err := s.prior.file.Close(); err != nil {
			return err
		}
		s.prior.file = nil
	}
	if err := os.Rename(s.frontier.Name(), s.checkpointPath); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(s.checkpointPath))
}

func (s *closeoutStage) nextDelta() (closeoutDelta, bool, error) {
	for s.planRead.Scan() {
		fields := strings.SplitN(s.planRead.Text(), "\t", 4)
		if len(fields) != 4 {
			return closeoutDelta{}, false, errors.New("invalid closeout recheck plan")
		}
		if fields[2] == "true" {
			continue
		}
		ordinal, ordinalErr := strconv.ParseInt(fields[0], 10, 64)
		offset, offsetErr := strconv.ParseInt(fields[1], 10, 64)
		if ordinalErr != nil || offsetErr != nil || ordinal < 0 || offset < 0 || offset%closeoutRecordBytes != 0 || fields[2] != "false" || fields[3] == "" {
			return closeoutDelta{}, false, errors.New("invalid closeout recheck plan")
		}
		return closeoutDelta{closeoutName{fields[3], ordinal}, offset}, true, nil
	}
	return closeoutDelta{}, false, s.planRead.Err()
}
