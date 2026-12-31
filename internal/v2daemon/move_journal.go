package v2daemon

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/bloom"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

const journalCheckpoint = "checkpoint"

const (
	journalPending byte = iota
	journalReceived
	journalVerified
)

// Each request is an indexed write batch. Pebble appends the batch and its
// progress checkpoint together to the WAL and keeps the digest index on disk.
// The JSON record only publishes the latest checkpoint to lock-free readers.
type moveJournal struct {
	db     *pebble.DB
	record *moveRecord
	dir    string
}

func (a *MoveAdmin) openMoveJournal(m *moveRecord) (*moveJournal, error) {
	dir := filepath.Join(a.root, m.ID)
	if a.journal != nil && a.journal.dir != dir {
		if err := a.closeMoveJournal(); err != nil {
			return nil, err
		}
	}
	j := a.journal
	if j == nil {
		db, err := pebble.Open(filepath.Join(dir, "journal"), &pebble.Options{
			MaxOpenFiles: 128,
			MemTableSize: 16 << 20,
			Levels:       []pebble.LevelOptions{{FilterPolicy: bloom.FilterPolicy(10)}},
		})
		if err != nil {
			return nil, err
		}
		j = &moveJournal{db: db, dir: dir}
		a.journal = j
	}
	j.record = m
	b, closeValue, err := j.db.Get([]byte(journalCheckpoint))
	switch {
	case errors.Is(err, pebble.ErrNotFound):
		if m.Journal.ManifestFiles != 0 || m.Journal.TransferFiles != 0 {
			err = errors.New("move checkpoint missing")
			break
		}
		return j, nil
	case err == nil:
		var checkpoint moveRecord
		err = errors.Join(json.Unmarshal(b, &checkpoint), closeValue.Close())
		if err == nil && (checkpoint.ID != m.ID || checkpoint.Version != moveJournalVersion || checkpoint.Journal == nil) {
			err = errors.New("invalid move checkpoint")
		}
		if err == nil {
			*m = checkpoint
			return j, nil
		}
	}
	return nil, errors.Join(err, a.closeMoveJournal())
}

// Close releases the cached receipt index after the HTTP listener stops.
func (a *MoveAdmin) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.closeMoveJournal()
}

func (a *MoveAdmin) closeMoveJournal() error {
	if a.journal == nil {
		return nil
	}
	j := a.journal
	a.journal = nil
	return j.db.Close()
}

func (j *moveJournal) publish() error {
	b, err := json.Marshal(j.record)
	if err != nil {
		return err
	}
	return writeMoveFile(j.dir, "record.json", b)
}

func (j *moveJournal) commit(batch *pebble.Batch) error {
	b, err := json.Marshal(j.record)
	if err != nil {
		return err
	}
	if err = batch.Set([]byte(journalCheckpoint), b, nil); err != nil {
		return err
	}
	if err = batch.Commit(pebble.Sync); err != nil {
		return err
	}
	return j.publish()
}

func (a *MoveAdmin) recoverMoveJournal(m *moveRecord) error {
	j, err := a.openMoveJournal(m)
	if err != nil {
		return err
	}
	return errors.Join(j.publish(), a.closeMoveJournal())
}

func (a *MoveAdmin) startMoveJournal(q MoveJournalRequest) (*moveRecord, error) {
	if !validMoveID(q.Root) || q.Files <= 0 {
		return nil, errors.New("invalid move manifest")
	}
	if q.Export != nil && (q.Export.Epoch == 0 || q.Export.Manifest == (v2part.Digest{})) {
		return nil, errors.New("invalid fenced move export")
	}
	if q.Mount && a.mountFence == nil {
		return nil, errors.New("coverage mounting requires an intake fence")
	}
	identity := q
	if !q.Mount {
		identity.Now = 0
	}
	b, err := json.Marshal(identity)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(b)
	id := hex.EncodeToString(sum[:])
	if m, err := a.load(id); err == nil {
		if m.Version != moveJournalVersion || q.Now != 0 && q.Now != m.Request.Now {
			return nil, errors.New("move version or adoption clock changed")
		}
		return m, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if q.Now == 0 {
		q.Now = time.Now().Unix()
	}
	if q.Now < 1 || q.Now > math.MaxUint32 {
		return nil, errors.New("invalid move clock")
	}
	if err := a.requireMoveVersion(); err != nil {
		return nil, err
	}
	dir := filepath.Join(a.root, id)
	if err := os.MkdirAll(filepath.Join(dir, "files"), 0700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(dir, "journal"), 0700); err != nil {
		return nil, err
	}
	m := a.newMoveRecord(id, q.Now, nil, "pending")
	m.Version = moveJournalVersion
	m.JournalExport = q.Export
	m.CoverageMount = q.Mount
	m.PartsTotal = q.Files
	m.ManifestNext = q.Root
	m.Journal = &MoveJournalProgress{}
	for i := range m.Owners {
		m.Owners[i].PartsTotal = q.Files
	}
	j := moveJournal{record: m, dir: dir}
	if err := j.publish(); err != nil {
		return nil, err
	}
	return m, syncDir(filepath.Dir(a.root))
}

func (a *MoveAdmin) serveMoveJournal(w http.ResponseWriter, r *http.Request, action string) bool {
	var response any
	var err error
	switch action {
	case "start":
		var q MoveJournalRequest
		err = decodeMoveRequest(w, r, 4096, &q)
		if err == nil {
			var m *moveRecord
			m, err = a.startMoveJournal(q)
			if err == nil {
				response = m.status()
			}
		}
	case "manifest", "batch", "adopt":
		var m *moveRecord
		m, err = a.load(r.URL.Query().Get("id"))
		if action == "adopt" && (err != nil || m.Version != moveJournalVersion) {
			return false
		}
		if err == nil && m.Version != moveJournalVersion {
			err = errors.New("move has no receipt journal")
		}
		if err == nil {
			response, err = a.moveJournalAction(w, r, action, m)
		}
	default:
		return false
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
	} else {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(response)
	}
	return true
}

func decodeMoveRequest(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any) error {
	if r.Method != http.MethodPost {
		return errors.New("move request requires POST")
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBytes))
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		return errors.New("unexpected data after move request")
	}
	return nil
}

func (a *MoveAdmin) moveJournalAction(w http.ResponseWriter, r *http.Request, action string, m *moveRecord) (response any, err error) {
	if action == "batch" {
		if r.Method != http.MethodGet && r.Method != http.MethodPut {
			return nil, errors.New("move batch requires GET or PUT")
		}
	} else if r.Method != http.MethodPost {
		return nil, errors.New("move request requires POST")
	}
	if m.Done {
		if action == "batch" && r.Method == http.MethodGet {
			return MoveBatch{Start: m.PartsTotal}, nil
		}
		return m.status(), a.cleanup(m)
	}
	j, err := a.openMoveJournal(m)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil && r.Context().Err() == nil {
			err = errors.Join(err, a.saveJournalFailure(m.ID, err))
		}
		if err == nil && m.Done {
			if err = a.closeMoveJournal(); err == nil {
				err = a.cleanup(m)
			}
		}
	}()
	// The receipt commit can survive an interrupted status publication.
	if m.Done {
		if action == "batch" && r.Method == http.MethodGet {
			return MoveBatch{Start: m.PartsTotal}, j.publish()
		}
		return m.status(), j.publish()
	}
	if action == "batch" && r.Method == http.MethodGet {
		plan, _, err := j.plan()
		return plan, err
	}
	var start int
	if action != "adopt" {
		start, err = strconv.Atoi(r.URL.Query().Get("start"))
		if err != nil || start < 0 {
			return nil, errors.New("invalid move batch start")
		}
	}
	switch action {
	case "manifest":
		var chunk MoveManifestChunk
		err = decodeMoveRequest(w, r, MoveManifestBytes, &chunk)
		if err == nil {
			err = j.addManifest(start, chunk)
		}
		if err == nil {
			a.boundary("move-manifest-batch")
		}
	case "batch":
		stream := r.URL.Query().Get("stream") == "1"
		if stream && !j.canStream() {
			return nil, errors.New("move batch does not support streamed coverage")
		}
		err = a.receiveMoveBatch(r.Context(), j, start, r.Body, stream)
	case "adopt":
		err = a.adoptJournal(r.Context(), j)
	}
	if err != nil {
		return nil, err
	}
	return m.status(), nil
}

func (a *MoveAdmin) saveJournalFailure(id string, failure error) error {
	// Discard any changes in the failed request's uncommitted batch.
	m, err := a.load(id)
	if err != nil {
		return err
	}
	j, err := a.openMoveJournal(m)
	if err != nil || m.Done {
		return err
	}
	m.recordFailure(failure)
	batch := j.db.NewBatch()
	defer batch.Close()
	return j.commit(batch)
}

func ordinalKey(prefix byte, i int) []byte {
	return binary.BigEndian.AppendUint64([]byte{prefix}, uint64(i))
}

func digestKey(prefix byte, digest string) []byte {
	key, _ := hex.AppendDecode([]byte{prefix}, []byte(digest))
	return key
}

func (j *moveJournal) addManifest(start int, c MoveManifestChunk) (err error) {
	m := j.record
	if len(c.Parts) == 0 || len(c.Parts) > MoveBatchFiles || c.Next != "" && !validMoveID(c.Next) {
		return errors.New("invalid move manifest chunk")
	}
	_, digest, err := c.Encode()
	if err != nil {
		return err
	}
	chunkKey := ordinalKey('c', start)
	if start < m.Journal.ManifestFiles {
		b, closer, err := j.db.Get(chunkKey)
		if err != nil {
			return err
		}
		same := string(b) == digest
		if err = closer.Close(); err != nil {
			return err
		}
		if !same {
			return errors.New("move manifest chunk changed")
		}
		return j.publish()
	}
	if start != m.Journal.ManifestFiles || digest != m.ManifestNext ||
		len(c.Parts) > m.PartsTotal-start || (c.Next == "") != (len(c.Parts) == m.PartsTotal-start) {
		return errors.New("unexpected move manifest chunk")
	}
	batch := j.db.NewIndexedBatch()
	defer func() { err = errors.Join(err, batch.Close()) }()
	for i, p := range c.Parts {
		if !p.Valid() || p.Bytes > math.MaxInt64-m.BytesTotal {
			return errors.New("invalid immutable move file")
		}
		key := digestKey('f', p.ID)
		if _, closer, err := batch.Get(key); err == nil {
			return errors.Join(errors.New("duplicate immutable move file"), closer.Close())
		} else if !errors.Is(err, pebble.ErrNotFound) {
			return err
		}
		value := binary.BigEndian.AppendUint64([]byte{journalPending}, uint64(p.Bytes))
		if p.Dictionary != nil {
			m.ManifestHasDictionaries = true
			b, err := json.Marshal(p.Dictionary)
			if err != nil {
				return err
			}
			value = append(value, b...)
		}
		if err := batch.Set(key, value, nil); err != nil {
			return err
		}
		ordinal := binary.BigEndian.AppendUint64(key[1:], uint64(p.Bytes))
		ordinal = binary.BigEndian.AppendUint64(ordinal, uint64(start+len(c.Parts)))
		if err := batch.Set(ordinalKey('o', start+i), ordinal, nil); err != nil {
			return err
		}
		m.BytesTotal += p.Bytes
	}
	if err := batch.Set(chunkKey, []byte(digest), nil); err != nil {
		return err
	}
	m.Journal.ManifestFiles += len(c.Parts)
	m.ManifestNext = c.Next
	for i := range m.Owners {
		m.Owners[i].BytesTotal = m.BytesTotal
	}
	return j.commit(batch)
}

type moveJournalFile struct {
	digest     string
	size       int64
	state      byte
	dictionary *v2core.MoveDictionary
}

func lookupMoveFile(reader pebble.Reader, digest string, withDictionary bool) (f moveJournalFile, err error) {
	b, c, err := reader.Get(digestKey('f', digest))
	if err != nil {
		return f, err
	}
	defer func() { err = errors.Join(err, c.Close()) }()
	if len(b) < 9 || b[0] < journalPending || b[0] > journalVerified {
		return f, errors.New("invalid move file index")
	}
	f = moveJournalFile{digest: digest, state: b[0], size: int64(binary.BigEndian.Uint64(b[1:9]))}
	if withDictionary && len(b) > 9 {
		err = json.Unmarshal(b[9:], &f.dictionary)
	}
	return f, err
}

func (j *moveJournal) plan() (plan MoveBatch, files []moveJournalFile, err error) {
	m := j.record
	plan.Start = m.Journal.TransferFiles
	plan.Stream = j.canStream()
	if m.Journal.ManifestFiles != m.PartsTotal {
		return plan, nil, errors.New("move manifest incomplete")
	}
	iter, err := j.db.NewIter(&pebble.IterOptions{
		LowerBound: ordinalKey('o', plan.Start),
		UpperBound: ordinalKey('o', plan.Start+min(MoveBatchFiles, m.PartsTotal-plan.Start)),
	})
	if err != nil {
		return plan, nil, err
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	var bytes int64
	for valid := iter.First(); valid; valid = iter.Next() {
		b, err := iter.ValueAndErr()
		if err != nil {
			return plan, nil, err
		}
		if len(b) != sha256.Size+16 || binary.BigEndian.Uint64(iter.Key()[1:]) != uint64(plan.Start+len(files)) {
			return plan, nil, errors.New("invalid move ordinal index")
		}
		f := moveJournalFile{
			digest: hex.EncodeToString(b[:sha256.Size]),
			size:   int64(binary.BigEndian.Uint64(b[sha256.Size:])),
		}
		if len(files) > 0 && f.size > moveBatchBytes-bytes {
			break
		}
		plan.Files = append(plan.Files, f.digest)
		files = append(files, f)
		bytes += f.size
		if uint64(plan.Start+len(files)) == binary.BigEndian.Uint64(b[sha256.Size+8:]) {
			break
		}
	}
	if len(files) == 0 && plan.Start != m.PartsTotal && iter.Error() == nil {
		return plan, nil, errors.New("missing move ordinal index")
	}
	return plan, files, iter.Error()
}

func (j *moveJournal) canStream() bool {
	return j.record.CoverageMount && !j.record.ManifestHasDictionaries
}

func (j *moveJournal) filePath(digest string) string {
	return filepath.Join(j.dir, "files", digest+".part")
}
