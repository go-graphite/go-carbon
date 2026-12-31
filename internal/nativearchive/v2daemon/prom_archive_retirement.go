package v2daemon

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

const promJournalRetirementName = "journal-retired"

type promJournalRetirement struct {
	through uint64
	digest  v2part.Digest
}

func (p *PrometheusStore) readJournalRetirement() (promJournalRetirement, error) {
	var retired promJournalRetirement
	f, err := os.Open(filepath.Join(p.checkpoints, promJournalRetirementName))
	if errors.Is(err, os.ErrNotExist) {
		return retired, nil
	}
	if err != nil {
		return retired, err
	}
	defer f.Close()
	const bodyBytes = len(v2part.PartID{}) + 8 + sha256.Size
	raw, err := io.ReadAll(io.LimitReader(f, int64(bodyBytes+sha256.Size+1)))
	if err != nil {
		return retired, err
	}
	if len(raw) != bodyBytes+sha256.Size || !bytes.Equal(raw[:len(p.id)], p.id[:]) {
		return retired, errors.New("invalid Prometheus journal retirement record")
	}
	sum := sha256.Sum256(raw[:bodyBytes])
	if !bytes.Equal(sum[:], raw[bodyBytes:]) {
		return retired, errors.New("invalid Prometheus journal retirement checksum")
	}
	retired.through = binary.LittleEndian.Uint64(raw[len(p.id):])
	copy(retired.digest[:], raw[len(p.id)+8:bodyBytes])
	if retired.through == 0 || retired.digest == (v2part.Digest{}) {
		return retired, errors.New("invalid Prometheus journal retirement frontier")
	}
	return retired, nil
}

// Publish and sync the authorized frontier before any unlink. Recovery can
// then finish the sweep even if the process died between individual unlinks.
func (p *PrometheusStore) markJournalRetired(retired promJournalRetirement) error {
	raw := append([]byte(nil), p.id[:]...)
	raw = binary.LittleEndian.AppendUint64(raw, retired.through)
	raw = append(raw, retired.digest[:]...)
	sum := sha256.Sum256(raw)
	path := filepath.Join(p.checkpoints, promJournalRetirementName)
	temp := path + ".tmp"
	if err := os.Remove(temp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer os.Remove(temp)
	if _, err = f.Write(append(raw, sum[:]...)); err == nil {
		err = filesync.File(f)
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := os.Rename(temp, path); err != nil {
		return err
	}
	return syncPrometheusDir(p.checkpoints)
}

func (p *PrometheusStore) retireCheckpointedJournal(through uint64, digest v2part.Digest, groups []promCheckpointGroup) promJournalRetirement {
	retired := promJournalRetirement{through: through, digest: digest}
	logger := zapwriter.Logger("prometheus")
	if err := p.markJournalRetired(retired); err != nil {
		logger.Warn("publish Prometheus journal retirement", zap.Uint64("through", through), zap.Error(err))
		return promJournalRetirement{}
	}
	if p.checkpointStage != nil {
		p.checkpointStage("retirement-marked")
	}
	for _, group := range groups {
		if err := p.unlinkCheckpointedGroup(group.first, through); err != nil {
			logger.Warn("retire Prometheus journal group", zap.Uint64("first", group.first), zap.Error(err))
			break
		}
		if p.checkpointStage != nil {
			p.checkpointStage("journal-unlinked")
		}
	}
	if err := syncPrometheusDir(p.journal); err != nil {
		logger.Warn("sync retired Prometheus journal", zap.Error(err))
	}
	return retired
}

func (p *PrometheusStore) unlinkCheckpointedGroup(first, through uint64) error {
	if first == 0 || first > through {
		return fmt.Errorf("Prometheus journal group %d outside retirement frontier %d", first, through)
	}
	err := os.Remove(filepath.Join(p.journal, promSequence("request", first)))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}
