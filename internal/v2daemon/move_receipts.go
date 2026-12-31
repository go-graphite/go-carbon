package v2daemon

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"golang.org/x/sync/errgroup"
)

func (a *MoveAdmin) receiveMoveBatch(ctx context.Context, j *moveJournal, start int, body io.Reader) (err error) {
	m := j.record
	if start < m.Journal.TransferFiles {
		_, closer, err := j.db.Get(ordinalKey('t', start))
		if err != nil {
			return err
		}
		return errors.Join(closer.Close(), j.publish())
	}
	if start != m.Journal.TransferFiles {
		return errors.New("unexpected move transfer batch")
	}
	_, files, err := j.plan()
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return errors.New("move transfer is complete")
	}
	batch := j.db.NewIndexedBatch()
	defer func() { err = errors.Join(err, batch.Close()) }()
	input := bufio.NewReaderSize(body, 64<<10)
	scratch := make([]byte, 64<<10)
	descriptors := make(map[string]v2part.Descriptor)
	// Only the receiving goroutine touches the journal batch. Coverage scans
	// read immutable files while it receives the remaining bytes. All scans
	// must finish successfully before any receipt in this batch is committed.
	scanParent, cancel := context.WithCancel(ctx)
	scans, scanCtx := errgroup.WithContext(scanParent)
	scans.SetLimit(cap(a.coverageScans))
	defer func() {
		cancel()
		_ = scans.Wait()
	}()
	var validationNanos atomic.Int64
	verify := func(part v2core.MovePart) error {
		if !m.CoverageMount {
			return v2core.VerifyMovePart(ctx, part.Path, part.Descriptor, part.Dictionary)
		}
		scans.Go(func() error {
			nanos, err := a.scanCoverageFile(scanCtx, part)
			validationNanos.Add(nanos)
			return err
		})
		return nil
	}
	for i, f := range files {
		if err := ctx.Err(); err != nil {
			return err
		}
		if scanCtx.Err() != nil {
			return errors.Join(scans.Wait(), ctx.Err())
		}
		prefix, _ := input.Peek(1)
		couldBeDescriptor := f.size > 0 && f.size <= v2part.MaxDescriptorBytes && len(prefix) == 1 && prefix[0] == '{'
		if err := receiveJournalFile(j.filePath(f.digest), f, input, scratch); err != nil {
			return err
		}
		m.BytesTransferred += f.size
		if err := j.checkJournalFile(batch, descriptors, f, couldBeDescriptor, verify); err != nil {
			return err
		}
		if i == 0 {
			a.boundary("move-receipt-mid-batch")
		}
	}
	if _, err := input.ReadByte(); !errors.Is(err, io.EOF) {
		return errors.New("unexpected data after move transfer batch")
	}
	if err := syncDir(filepath.Join(j.dir, "files")); err != nil {
		return err
	}
	if err := scans.Wait(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.ValidationNanos += validationNanos.Load()
	if err := batch.Set(ordinalKey('t', start), nil, nil); err != nil {
		return err
	}
	m.Journal.TransferFiles += len(files)
	m.Phase = "received"
	if m.PartsDone == m.PartsTotal {
		m.Phase = "verified"
	}
	for i := range m.Owners {
		m.Owners[i].State = m.Phase
	}
	if err := j.commit(batch); err != nil {
		return err
	}
	a.boundary("move-receipt-batch")
	return nil
}

func receiveJournalFile(path string, file moveJournalFile, body io.Reader, scratch []byte) error {
	stage := path + ".partial"
	f, err := os.OpenFile(stage, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	h := sha256.New()
	n, err := io.CopyBuffer(io.MultiWriter(f, h), io.LimitReader(body, file.size), scratch)
	if err == nil && (n != file.size || hex.EncodeToString(h.Sum(nil)) != file.digest) {
		err = errors.New("move part checksum or size mismatch")
	}
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err == nil {
		err = os.Rename(stage, path)
	}
	if err != nil {
		_ = os.Remove(stage)
	}
	return err
}

func (j *moveJournal) setJournalFileState(batch *pebble.Batch, f moveJournalFile, state byte) error {
	key := digestKey('f', f.digest)
	// The ordered plan and descriptor target lookup supply the immutable size.
	// Only dictionary moves need to copy data from the previous index value.
	if !j.record.ManifestHasDictionaries {
		return batch.Set(key, binary.BigEndian.AppendUint64([]byte{state}, uint64(f.size)), nil)
	}
	value, closer, err := batch.Get(key)
	if err != nil {
		return err
	}
	if len(value) < 9 || state <= value[0] {
		return errors.Join(errors.New("invalid move file state change"), closer.Close())
	}
	err = batch.Set(key, append([]byte{state}, value[1:]...), nil)
	return errors.Join(err, closer.Close())
}

func (j *moveJournal) markJournalVerified(batch *pebble.Batch, f moveJournalFile) error {
	if err := j.setJournalFileState(batch, f, journalVerified); err != nil {
		return err
	}
	j.record.PartsDone++
	j.record.VerifyCount++
	j.record.BytesDone += f.size
	return nil
}

func (j *moveJournal) checkJournalFile(batch *pebble.Batch, descriptors map[string]v2part.Descriptor, f moveJournalFile, couldBeDescriptor bool, verify func(v2core.MovePart) error) error {
	if d, ok := descriptors[f.digest]; ok {
		return j.verifyJournalSST(batch, f, d, verify)
	}
	binding, err := journalBinding(batch, digestKey('s', f.digest))
	if err != nil {
		return err
	}
	if binding != "" {
		d, err := j.readJournalDescriptor(binding)
		if err != nil {
			return err
		}
		return j.verifyJournalSST(batch, f, d, verify)
	}
	if !couldBeDescriptor {
		return j.setJournalFileState(batch, f, journalReceived)
	}
	b, err := os.ReadFile(j.filePath(f.digest))
	if err != nil {
		return err
	}
	d, err := v2part.ParseDescriptor(b)
	if err != nil {
		// An SST can precede its descriptor. Its receipt remains received
		// until the opposite half arrives and the existing verifier accepts it.
		return j.setJournalFileState(batch, f, journalReceived)
	}
	name := hex.EncodeToString(d.SHA256[:])
	part, err := lookupMoveFile(batch, name, false)
	if errors.Is(err, pebble.ErrNotFound) || name == f.digest {
		return errors.New("move descriptor lacks SST")
	}
	if err != nil {
		return err
	}
	key := digestKey('s', name)
	prior, err := journalBinding(batch, key)
	if err != nil {
		return err
	}
	if prior != "" {
		return errors.New("move descriptor changed for immutable part")
	}
	digest, _ := hex.DecodeString(f.digest)
	if err := batch.Set(key, digest, nil); err != nil {
		return err
	}
	if err := j.markJournalVerified(batch, f); err != nil {
		return err
	}
	if part.state == journalReceived {
		return j.verifyJournalSST(batch, part, d, verify)
	}
	if part.state != journalPending {
		return errors.New("move descriptor target is not an SST")
	}
	descriptors[name] = d
	return nil
}

func journalBinding(reader pebble.Reader, key []byte) (string, error) {
	b, c, err := reader.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(b), c.Close()
}

func (j *moveJournal) readJournalDescriptor(binding string) (v2part.Descriptor, error) {
	b, err := os.ReadFile(j.filePath(binding))
	if err != nil {
		return v2part.Descriptor{}, err
	}
	return v2part.ParseDescriptor(b)
}

func (j *moveJournal) verifyJournalSST(batch *pebble.Batch, f moveJournalFile, descriptor v2part.Descriptor, verify func(v2core.MovePart) error) error {
	var dictionary *v2core.MoveDictionary
	if j.record.ManifestHasDictionaries {
		file, err := lookupMoveFile(batch, f.digest, true)
		if err != nil {
			return err
		}
		dictionary = file.dictionary
	}
	part := v2core.MovePart{Path: j.filePath(f.digest), Descriptor: descriptor, Dictionary: dictionary}
	if err := verify(part); err != nil {
		return err
	}
	return j.markJournalVerified(batch, f)
}

func (j *moveJournal) adoptionParts() (parts []v2core.MovePart, err error) {
	iter, err := j.db.NewIter(&pebble.IterOptions{LowerBound: []byte{'s'}, UpperBound: []byte{'t'}})
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	for valid := iter.First(); valid; valid = iter.Next() {
		value, err := iter.ValueAndErr()
		if err != nil {
			return nil, err
		}
		digest := hex.EncodeToString(iter.Key()[1:])
		descriptor, err := j.readJournalDescriptor(hex.EncodeToString(value))
		if err != nil {
			return nil, err
		}
		file, err := lookupMoveFile(j.db, digest, true)
		if err != nil {
			return nil, err
		}
		parts = append(parts, v2core.MovePart{Path: j.filePath(digest), Descriptor: descriptor, Dictionary: file.dictionary})
	}
	return parts, iter.Error()
}

func (a *MoveAdmin) adoptJournal(ctx context.Context, j *moveJournal) error {
	m := j.record
	if m.Journal.TransferFiles != m.PartsTotal || m.PartsDone != m.PartsTotal {
		return errors.New("move still has unverified parts")
	}
	parts, err := j.adoptionParts()
	if err != nil {
		return err
	}
	if len(parts) == 0 {
		return errors.New("no move descriptors")
	}
	if m.CoverageMount {
		err = a.mountParts(ctx, m, parts)
	} else {
		err = a.adoptJournalOwners(ctx, j, parts)
	}
	if err != nil {
		return err
	}
	for i := range m.Owners {
		finishJournalOwner(m, i)
	}
	m.markDone()
	batch := j.db.NewBatch()
	defer batch.Close()
	if err := j.commit(batch); err != nil {
		return err
	}
	if m.CoverageMount && a.mountVisible != nil {
		a.mountVisible()
	}
	return nil
}

func finishJournalOwner(m *moveRecord, owner int) {
	o := &m.Owners[owner]
	o.State, o.Reason = "active", ""
	o.PartsDone, o.BytesDone = o.PartsTotal, o.BytesTotal
}

func (a *MoveAdmin) adoptJournalOwners(ctx context.Context, j *moveJournal, parts []v2core.MovePart) error {
	m := j.record
	p, err := v2core.PrepareVerifiedMove(ctx, filepath.Join(j.dir, "files"), parts)
	if err != nil {
		return err
	}
	activation, err := m.activation(p.Activation)
	if err != nil {
		return errors.Join(err, p.Close())
	}
	p.SkipOwner = func(owner int) bool { return m.Owners[owner].State == "active" }
	batch := j.db.NewIndexedBatch()
	defer batch.Close()
	p.Progress = func(owner int, sum [32]byte, state string) error {
		if state == "active" {
			finishJournalOwner(m, owner)
			if !slices.ContainsFunc(m.Owners, func(o MoveOwnerStatus) bool { return o.State != "active" }) {
				m.Phase = "active"
			}
		} else {
			key := append(ordinalKey('a', owner), sum[:]...)
			if _, c, err := batch.Get(key); err == nil {
				return c.Close()
			} else if !errors.Is(err, pebble.ErrNotFound) {
				return err
			}
			f, err := lookupMoveFile(j.db, hex.EncodeToString(sum[:]), false)
			if err != nil {
				return err
			}
			if err := batch.Set(key, nil, nil); err != nil {
				return err
			}
			o := &m.Owners[owner]
			o.State = "staged"
			o.PartsDone++
			o.BytesDone += f.size
			m.Phase = "staged"
			if batch.Count() < MoveBatchFiles {
				return nil
			}
		}
		if err := j.commit(batch); err != nil {
			return err
		}
		batch.Reset()
		return nil
	}
	if err := errors.Join(a.adopt(ctx, p, m.Request.Now), p.Close()); err != nil {
		return err
	}
	m.Activation = activation
	return nil
}
