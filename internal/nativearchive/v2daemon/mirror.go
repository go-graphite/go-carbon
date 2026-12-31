package v2daemon

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"os"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2recv"
	"github.com/go-graphite/go-carbon/points"
)

const (
	// MirrorBatchPoints bounds the staged request and its encoding scratch.
	MirrorBatchPoints = 512
	mirrorSession     = "classic-shadow-session"
	mirrorKey         = "classic-shadow"
)

// MirrorCheckpoint identifies an exact ordered prefix of classic admissions
// since the converted baseline. The hash includes names, timestamps and value
// bits, so retries can validate a prefix even when batch boundaries change.
type MirrorCheckpoint struct {
	Points uint64            `json:"points"`
	Digest [sha256.Size]byte `json:"digest"`
}

func (c MirrorCheckpoint) String() string {
	return hex.EncodeToString(c.Digest[:])
}

func (c *MirrorCheckpoint) Add(p v2recv.Point) {
	var input [sha256.Size + 16 + points.MaxMetricNameBytes]byte
	copy(input[:], c.Digest[:])
	binary.LittleEndian.PutUint64(input[32:40], uint64(p.Timestamp))
	binary.LittleEndian.PutUint64(input[40:48], math.Float64bits(p.Value))
	c.Digest = sha256.Sum256(input[:48+copy(input[48:], p.Name)])
	c.Points++
}

func (c MirrorCheckpoint) valid() bool {
	return (c.Points == 0) == (c.Digest == [sha256.Size]byte{})
}

// Mirror owns the packed archive exclusively. Use one goroutine for its
// lifetime. There is no receiver or separate writer on this path.
type Mirror struct {
	store    *Store
	root     *os.Root
	intake   *intake
	closeErr error
}

func OpenMirror(ctx context.Context, path string) (_ *Mirror, err error) {
	s, err := Open(ctx, path)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, s.Close())
		}
	}()
	root, err := s.writer.OpenIntakeRoot()
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, root.Close())
		}
	}()
	i, err := s.recoverIntake(ctx, root)
	if err != nil {
		return nil, err
	}
	return &Mirror{store: s, root: root, intake: i}, nil
}

func (m *Mirror) Checkpoint() MirrorCheckpoint { return m.intake.mirror }

// ClaimLive consumes the baseline owner's one live admission session. Even a
// clean stop can be followed by classic-only writes, so a restart requires an
// explicit catch-up before it is allowed to advance the native prefix.
func (m *Mirror) ClaimLive() error {
	err := m.markSession()
	if errors.Is(err, os.ErrExist) {
		return errors.New("classic shadow requires verified catch-up before resuming")
	}
	return err
}

func (m *Mirror) markSession() error {
	f, err := m.root.OpenFile(mirrorSession, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return m.syncRoot()
}

// BeginCatchUp keeps live admission disabled even if the replay fails partway.
func (m *Mirror) BeginCatchUp() error {
	if err := m.markSession(); !errors.Is(err, os.ErrExist) {
		return err
	}
	return m.syncRoot()
}

// FinishCatchUp permits one new live session. Callers must have reconciled
// the complete gap from the saved checkpoint to the quiesced classic source.
func (m *Mirror) FinishCatchUp() error {
	if err := m.root.Remove(mirrorSession); err != nil {
		return err
	}
	return m.syncRoot()
}

func (m *Mirror) syncRoot() error {
	d, err := m.root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// Apply uses the same durable journal and owner commit as Graphite Listen.
// Rejections are all-or-nothing so the source cursor cannot cross a gap.
func (m *Mirror) Apply(batch []v2recv.Point) error {
	if m.store.intakeErr != nil {
		return m.store.intakeErr
	}
	if len(batch) == 0 || len(batch) > MirrorBatchPoints {
		return errors.New("invalid classic shadow batch size")
	}
	next := m.intake.mirror
	for _, p := range batch {
		if p.Name == "" || len(p.Name) > points.MaxMetricNameBytes {
			return errors.New("invalid classic shadow name length")
		}
		next.Add(p)
	}
	_, err := m.store.receiveApplication(m.intake, batch, nil, &next)
	if err != nil {
		m.store.intakeErr = err
	}
	return err
}

func (m *Mirror) Close() error {
	if m.root != nil {
		m.closeErr = errors.Join(m.root.Close(), m.store.Close())
		m.root = nil
	}
	return m.closeErr
}
