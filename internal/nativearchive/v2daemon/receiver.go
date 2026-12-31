package v2daemon

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"os"

	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2recv"
	"github.com/go-graphite/go-carbon/internal/v2wire"
)

const (
	maxIntakeStreams = 1024
	orderShift       = 20
	maxIntakeSeq     = (1 << (63 - orderShift)) - 1
)

type intakeStep uint8

const (
	requestDurable intakeStep = iota + 1
	ownerCommitted
	checkpointDurable
	requestRetired
)

type intake struct {
	log      *inputlog.RequestLog
	sequence uint64
	receipts map[string]v2recv.Receipt
	mirror   MirrorCheckpoint
	resolve  func(string, int64, uint64, uint64) (v2part.Row, bool, error)
	observe  func(intakeStep)
}

func (i *intake) reached(step intakeStep) {
	if i.observe != nil {
		i.observe(step)
	}
}

type application struct {
	Rows    []v2part.Row
	Receipt *v2recv.Receipt
	Mirror  *MirrorCheckpoint `json:",omitempty"`
}

func streamKey(r *v2recv.Receipt) string { return hex.EncodeToString(r.Stream[:]) }

// Listen opens an explicit Graphite TCP endpoint and recovers its journal
// before accepting data. The store owns the listener through Close.
func (s *Store) Listen(ctx context.Context, address string, key []byte) (*v2recv.Server, error) {
	return s.listen(ctx, address, key, nil)
}

func (s *Store) listen(ctx context.Context, address string, key []byte, observe func(intakeStep)) (_ *v2recv.Server, err error) {
	s.listenMu.Lock()
	defer s.listenMu.Unlock()
	if s.closing.Load() {
		return nil, os.ErrClosed
	}
	if s.receiver != nil {
		return nil, errors.New("native intake listener already started")
	}
	if address == "" || len(key) != 0 && (len(key) < v2wire.MinKeyBytes || len(key) > 4096) {
		return nil, errors.New("native intake requires an address and an optional 32–4096 byte key")
	}
	l, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, l.Close())
		}
	}()

	s.mu.Lock()
	defer s.mu.Unlock()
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
	i.observe = observe
	s.intakeRoot = root
	s.receiver = v2recv.Start(l, key, func(points []v2recv.Point, receipt *v2recv.Receipt) (v2recv.Result, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.intakeErr != nil {
			return v2recv.Result{}, s.intakeErr
		}
		result, err := s.receive(i, points, receipt)
		if err != nil && !errors.Is(err, v2recv.ErrRequest) {
			s.intakeErr = err
		}
		return result, err
	})
	return s.receiver, nil
}

func (s *Store) recoverIntake(ctx context.Context, root *os.Root) (*intake, error) {
	journal, checkpoint, pending, err := inputlog.OpenRequestLog(root)
	if err != nil {
		return nil, err
	}
	i := &intake{log: journal, sequence: checkpoint.Sequence, receipts: make(map[string]v2recv.Receipt), resolve: s.writer.GraphiteResolver()}
	if checkpoint.Sequence != 0 {
		if err := i.restoreCheckpoint(checkpoint.Payload); err != nil {
			return nil, fmt.Errorf("decode native intake checkpoint: %w", err)
		}
	}
	if pending.Sequence != 0 {
		var app application
		if err := json.Unmarshal(pending.Payload, &app); err != nil {
			return nil, fmt.Errorf("decode pending native intake: %w", err)
		}
		if pending.Sequence > maxIntakeSeq || len(app.Rows) >= 1<<orderShift {
			return nil, errors.New("invalid pending native intake bounds")
		}
		if app.Receipt != nil {
			if retry, err := i.checkReceipt(app.Receipt); !app.Receipt.Position.Valid() || retry || err != nil {
				return nil, errors.New("invalid pending native intake receipt")
			}
		}
		if app.Mirror != nil && (app.Receipt != nil || len(app.Rows) == 0 || len(app.Rows) > MirrorBatchPoints ||
			!app.Mirror.valid() || app.Mirror.Points <= i.mirror.Points || app.Mirror.Points-i.mirror.Points != uint64(len(app.Rows))) {
			return nil, errors.New("invalid pending classic shadow checkpoint")
		}
		if err := s.commitIntake(ctx, i, pending.Sequence, app); err != nil {
			return nil, err
		}
	}
	return i, nil
}

// Keep the listener's checkpoint bytes unchanged when shadow has never
// written. The reserved key cannot collide with a client's hex stream ID.
func (i *intake) restoreCheckpoint(payload []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil {
		return err
	}
	if fields == nil || i.sequence > maxIntakeSeq {
		return errors.New("invalid native intake checkpoint")
	}
	if raw, ok := fields[mirrorKey]; ok {
		if err := json.Unmarshal(raw, &i.mirror); err != nil || !i.mirror.valid() || i.mirror.Points == 0 {
			return errors.New("invalid classic shadow checkpoint")
		}
		delete(fields, mirrorKey)
	}
	if len(fields) > maxIntakeStreams {
		return errors.New("too many native intake checkpoint streams")
	}
	for key, raw := range fields {
		var receipt v2recv.Receipt
		if err := json.Unmarshal(raw, &receipt); err != nil || !receipt.Position.Valid() || key != streamKey(&receipt) {
			return errors.New("invalid native intake checkpoint receipt")
		}
		i.receipts[key] = receipt
	}
	return nil
}

func (i *intake) checkpoint() ([]byte, error) {
	raw, err := json.Marshal(i.receipts)
	if err != nil || i.mirror.Points == 0 {
		return raw, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	shadow, err := json.Marshal(i.mirror)
	if err != nil {
		return nil, err
	}
	fields[mirrorKey] = shadow
	return json.Marshal(fields)
}

func (i *intake) checkReceipt(r *v2recv.Receipt) (bool, error) {
	previous, found := i.receipts[streamKey(r)]
	if found && *r == previous {
		return true, nil
	}
	if r.Sequence == 0 || r.Sequence-1 != previous.Sequence || !found && len(i.receipts) == maxIntakeStreams {
		return false, v2recv.ErrRequest
	}
	return false, nil
}

func (s *Store) receive(i *intake, points []v2recv.Point, receipt *v2recv.Receipt) (v2recv.Result, error) {
	return s.receiveApplication(i, points, receipt, nil)
}

func (s *Store) receiveApplication(i *intake, points []v2recv.Point, receipt *v2recv.Receipt, mirror *MirrorCheckpoint) (v2recv.Result, error) {
	if receipt != nil {
		retry, err := i.checkReceipt(receipt)
		if retry || err != nil {
			return v2recv.Result{Retry: retry}, err
		}
	}
	sequence := i.sequence + 1
	if sequence > maxIntakeSeq || len(points) >= 1<<orderShift {
		return v2recv.Result{}, errors.New("native intake sequence or point limit reached")
	}
	app := application{Rows: make([]v2part.Row, 0, len(points)), Receipt: receipt, Mirror: mirror}
	var rejected uint64
	for j, p := range points {
		// Native intake corrections sort after converted archive rows. The
		// durable request sequence and row position reproduce the same order
		// on every retry, including across restart.
		order := 1<<63 | sequence<<orderShift | uint64(j)
		row, ok, err := i.resolve(p.Name, p.Timestamp, math.Float64bits(p.Value), order)
		if err != nil {
			return v2recv.Result{}, err
		}
		if ok {
			app.Rows = append(app.Rows, row)
		} else {
			rejected++
		}
	}
	if mirror != nil && rejected != 0 {
		return v2recv.Result{}, fmt.Errorf("classic shadow rejected %d points outside the packed catalog or scopes: %w", rejected, v2recv.ErrRequest)
	}
	if receipt != nil && rejected != 0 {
		return v2recv.Result{}, v2recv.ErrRequest
	}
	result := v2recv.Result{Applied: uint64(len(app.Rows)), Rejected: rejected}
	if len(app.Rows) == 0 && receipt == nil {
		return result, nil
	}
	raw, err := json.Marshal(app)
	if err != nil {
		return v2recv.Result{}, err
	}
	if err := i.log.Stage(inputlog.RequestRecord{Sequence: sequence, Payload: raw}); err != nil {
		return v2recv.Result{}, err
	}
	i.reached(requestDurable)
	return result, s.commitIntake(context.Background(), i, sequence, app)
}

func (s *Store) commitIntake(ctx context.Context, i *intake, sequence uint64, app application) error {
	if _, err := s.writer.Apply(ctx, func(yield func(v2part.Row, error) bool) {
		for _, row := range app.Rows {
			if !yield(row, nil) {
				return
			}
		}
	}); err != nil {
		return fmt.Errorf("apply native intake request %d: %w", sequence, err)
	}
	i.reached(ownerCommitted)
	if app.Receipt != nil {
		i.receipts[streamKey(app.Receipt)] = *app.Receipt
	}
	if app.Mirror != nil {
		i.mirror = *app.Mirror
	}
	checkpoint, err := i.checkpoint()
	if err != nil {
		return err
	}
	if err := i.log.Checkpoint(inputlog.RequestRecord{Sequence: sequence, Payload: checkpoint}); err != nil {
		return err
	}
	i.reached(checkpointDurable)
	if err := i.log.Retire(); err != nil {
		return err
	}
	i.reached(requestRetired)
	i.sequence = sequence
	return nil
}
