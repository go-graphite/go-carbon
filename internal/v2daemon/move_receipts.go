package v2daemon

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/filestamp"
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
	verify := func(part v2core.MovePart, stamp filestamp.Stamp) error {
		if !m.CoverageMount {
			return v2core.VerifyMovePart(ctx, part.Path, part.Descriptor, part.Dictionary)
		}
		scans.Go(func() error {
			nanos, err := a.scanCoverageFile(scanCtx, part, stamp)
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
		n, stamp, err := receiveMoveFile(j.filePath(f.digest), io.LimitReader(input, f.size), scratch, f.size, f.digest, m.CoverageMount)
		if err != nil {
			return err
		}
		m.BytesTransferred += n
		if stamp != (filestamp.Stamp{}) {
			// A descriptor and its SST may land in separate batches.
			b, err := json.Marshal(stamp)
			if err != nil {
				return err
			}
			if err := batch.Set(digestKey('r', f.digest), b, nil); err != nil {
				return err
			}
		}
		if err := j.checkJournalFile(batch, descriptors, f, stamp, couldBeDescriptor, verify); err != nil {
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

// receiveMoveFile writes a fresh staging file and binds the upload checksum to
// the same open inode after syncing and renaming it. The caller syncs the
// directory before making its receipt durable.
func receiveMoveFile(path string, body io.Reader, scratch []byte, size int64, checksum string, coverage bool) (n int64, stamp filestamp.Stamp, err error) {
	stage := path + ".partial"
	if err := os.Remove(stage); err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, stamp, err
	}
	mode := os.FileMode(0600)
	if coverage {
		mode = 0400
	}
	f, err := os.OpenFile(stage, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return 0, stamp, err
	}
	defer func() {
		err = errors.Join(err, f.Close())
		if err != nil {
			_ = os.Remove(stage)
		}
	}()
	h := sha256.New()
	n, err = io.CopyBuffer(io.MultiWriter(f, h), body, scratch)
	if err != nil {
		return n, stamp, err
	}
	if n != size || hex.EncodeToString(h.Sum(nil)) != checksum {
		return n, stamp, errors.New("move part checksum or size mismatch")
	}
	if err := f.Sync(); err != nil {
		return n, stamp, err
	}
	if err := os.Rename(stage, path); err != nil {
		return n, stamp, err
	}
	if coverage {
		info, err := f.Stat()
		if err != nil {
			return n, stamp, err
		}
		// If the platform cannot supply an identity, use full verification.
		stamp, _ = filestamp.FromInfo(info)
	}
	return n, stamp, nil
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

func (j *moveJournal) checkJournalFile(batch *pebble.Batch, descriptors map[string]v2part.Descriptor, f moveJournalFile, stamp filestamp.Stamp, couldBeDescriptor bool, verify func(v2core.MovePart, filestamp.Stamp) error) error {
	if d, ok := descriptors[f.digest]; ok {
		return j.verifyJournalSST(batch, f, d, verify)
	}
	binding, err := journalBinding(batch, digestKey('s', f.digest))
	if err != nil {
		return err
	}
	if binding != "" {
		d, err := j.readJournalDescriptor(batch, binding)
		if err != nil {
			return err
		}
		return j.verifyJournalSST(batch, f, d, verify)
	}
	if !couldBeDescriptor {
		return j.setJournalFileState(batch, f, journalReceived)
	}
	b, err := readReceivedDescriptor(j.filePath(f.digest), stamp)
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

func (j *moveJournal) receivedStamp(reader pebble.Reader, digest string) (stamp filestamp.Stamp, err error) {
	if !j.record.CoverageMount {
		return stamp, nil
	}
	value, closer, err := reader.Get(digestKey('r', digest))
	if errors.Is(err, pebble.ErrNotFound) {
		return stamp, nil
	}
	if err != nil {
		return stamp, err
	}
	err = json.Unmarshal(value, &stamp)
	return stamp, errors.Join(err, closer.Close())
}

func (j *moveJournal) readJournalDescriptor(reader pebble.Reader, binding string) (v2part.Descriptor, error) {
	stamp, err := j.receivedStamp(reader, binding)
	if err != nil {
		return v2part.Descriptor{}, err
	}
	b, err := readReceivedDescriptor(j.filePath(binding), stamp)
	if err != nil {
		return v2part.Descriptor{}, err
	}
	return v2part.ParseDescriptor(b)
}

func (j *moveJournal) verifyJournalSST(batch *pebble.Batch, f moveJournalFile, descriptor v2part.Descriptor, verify func(v2core.MovePart, filestamp.Stamp) error) error {
	var dictionary *v2core.MoveDictionary
	if j.record.ManifestHasDictionaries {
		file, err := lookupMoveFile(batch, f.digest, true)
		if err != nil {
			return err
		}
		dictionary = file.dictionary
	}
	part := v2core.MovePart{Path: j.filePath(f.digest), Descriptor: descriptor, Dictionary: dictionary}
	stamp, err := j.receivedStamp(batch, f.digest)
	if err != nil {
		return err
	}
	if err := verify(part, stamp); err != nil {
		return err
	}
	if stamp != (filestamp.Stamp{}) {
		if err := batch.Delete(digestKey('r', f.digest), nil); err != nil {
			return err
		}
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
		descriptor, err := j.readJournalDescriptor(j.db, hex.EncodeToString(value))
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
