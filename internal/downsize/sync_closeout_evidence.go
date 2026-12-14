package downsize

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"sync"

	"github.com/go-graphite/go-carbon/buckyd"
)

type closeoutReadKind uint8

const (
	closeoutReadInfo closeoutReadKind = iota + 1
	closeoutReadDigest
	closeoutReadSum
	closeoutReadPoints
	closeoutReadExpiration
)

type closeoutReadKey struct {
	kind              closeoutReadKind
	step, from, until int64
}

type closeoutReadEvidence struct {
	key   closeoutReadKey
	limit int
	hash  [sha256.Size]byte
}

// Fixed-width records let the ordinal checkpoint reference the exact donor
// reads and bind them with its content stamp without growing old records.
const closeoutEvidenceBytes = 64

func encodeCloseoutEvidence(reads []closeoutReadEvidence) []byte {
	data := make([]byte, len(reads)*closeoutEvidenceBytes)
	for i, read := range reads {
		p := data[i*closeoutEvidenceBytes:]
		p[0] = byte(read.key.kind)
		binary.LittleEndian.PutUint32(p[4:8], uint32(read.limit))
		binary.LittleEndian.PutUint64(p[8:16], uint64(read.key.step))
		binary.LittleEndian.PutUint64(p[16:24], uint64(read.key.from))
		binary.LittleEndian.PutUint64(p[24:32], uint64(read.key.until))
		copy(p[32:64], read.hash[:])
	}
	return data
}

func decodeCloseoutEvidence(data []byte) []closeoutReadEvidence {
	reads := make([]closeoutReadEvidence, len(data)/closeoutEvidenceBytes)
	for i := range reads {
		p := data[i*closeoutEvidenceBytes:]
		read := &reads[i]
		read.key.kind = closeoutReadKind(p[0])
		read.limit = int(binary.LittleEndian.Uint32(p[4:8]))
		read.key.step = int64(binary.LittleEndian.Uint64(p[8:16]))
		read.key.from = int64(binary.LittleEndian.Uint64(p[16:24]))
		read.key.until = int64(binary.LittleEndian.Uint64(p[24:32]))
		copy(read.hash[:], p[32:64])
	}
	return reads
}

func closeoutEvidenceStamp(data []byte) (out syncProof) {
	sum := sha256.Sum256(data)
	copy(out[:], sum[:])
	return out
}

type closeoutEvidenceKey struct{}

// Capture the donor inputs the existing comparator actually used. Replay the
// same requests after comparison, bypassing its digest memo and protocol
// negotiation. Point arrays do not have to survive until the second read.
type closeoutEvidence struct {
	donor string
	mu    sync.Mutex
	names map[string][]closeoutReadEvidence
}

func observeCloseoutRead[T any](ctx context.Context, store string, names []string, key closeoutReadKey, got map[string]T, err error, fingerprint func(T) [sha256.Size]byte) {
	capture, _ := ctx.Value(closeoutEvidenceKey{}).(*closeoutEvidence)
	if capture == nil || capture.donor != store || err != nil {
		return
	}
	capture.mu.Lock()
	defer capture.mu.Unlock()
	for _, name := range names {
		if reads, needed := capture.names[name]; needed {
			capture.names[name] = append(reads, closeoutReadEvidence{key, len(names), closeoutFingerprint(got, name, fingerprint)})
		}
	}
}

func closeoutFingerprint[T any](got map[string]T, name string, fingerprint func(T) [sha256.Size]byte) [sha256.Size]byte {
	if value, found := got[name]; found {
		return fingerprint(value)
	}
	return [sha256.Size]byte{}
}

func closeoutInfoFingerprint(archives []syncArchive) [sha256.Size]byte {
	var buf [64]byte
	data := buf[:0]
	for _, a := range archives {
		data = binary.LittleEndian.AppendUint64(data, uint64(a.Step))
		data = binary.LittleEndian.AppendUint64(data, uint64(a.Points))
	}
	return sha256.Sum256(data)
}

func closeoutDigestFingerprint(digests []syncDigest) [sha256.Size]byte {
	var buf [128]byte
	data := buf[:0]
	for _, d := range digests {
		for _, value := range [...]int64{d.Step, d.Points, d.Count, d.From, d.Until, int64(len(d.Hash))} {
			data = binary.LittleEndian.AppendUint64(data, uint64(value))
		}
		data = append(data, d.Hash...)
	}
	return sha256.Sum256(data)
}

func closeoutPointsFingerprint(series syncSeries) [sha256.Size]byte {
	var buf [4096]byte
	h := sha256.New()
	data := binary.LittleEndian.AppendUint64(buf[:0], uint64(series.Start))
	data = binary.LittleEndian.AppendUint64(data, uint64(series.Step))
	for _, value := range series.Values {
		data = binary.LittleEndian.AppendUint64(data, math.Float64bits(value))
		if len(data) == len(buf) {
			h.Write(data)
			data = buf[:0]
		}
	}
	h.Write(data)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return sum
}

func closeoutExpirationFingerprint(evidence buckyd.ExpirationEvidence) [sha256.Size]byte {
	data, _ := json.Marshal(evidence)
	return sha256.Sum256(data)
}

func replayCloseoutEvidence(ctx context.Context, s *syncer, names []string, evidence map[string][]closeoutReadEvidence) error {
	type replay struct {
		key    closeoutReadKey
		names  []string
		hashes map[string][sha256.Size]byte
		limit  int
	}
	byKey := make(map[closeoutReadKey]*replay)
	var requests []*replay
	for _, name := range names {
		reads := evidence[name]
		if len(reads) == 0 {
			return fmt.Errorf("%w: no donor comparison input for %q", ErrSyncNotReady, name)
		}
		for _, read := range reads {
			if read.limit < 1 {
				return fmt.Errorf("%w: invalid donor read batch limit for %q", ErrSyncNotReady, name)
			}
			r := byKey[read.key]
			if r == nil {
				r = &replay{key: read.key, hashes: make(map[string][sha256.Size]byte), limit: read.limit}
				byKey[read.key] = r
				requests = append(requests, r)
			}
			if earlier, duplicate := r.hashes[name]; duplicate {
				if earlier != read.hash {
					return closeoutEvidenceChanged(name)
				}
				continue
			}
			r.names = append(r.names, name)
			r.hashes[name] = read.hash
			r.limit = max(r.limit, read.limit)
		}
	}
	for _, r := range requests {
		// In particular, keep the same bound as the comparator's point
		// fallback even when regrouping names from different checkpoints.
		for from := 0; from < len(r.names); from += r.limit {
			subset := r.names[from:min(from+r.limit, len(r.names))]
			if err := replayCloseoutRead(ctx, s, r.key, subset, r.hashes); err != nil {
				return err
			}
		}
	}
	return nil
}

func replayCloseoutRead(ctx context.Context, s *syncer, key closeoutReadKey, names []string, hashes map[string][sha256.Size]byte) error {
	donor := s.o.from[0]
	switch key.kind {
	case closeoutReadInfo:
		got, err := s.b.Info(ctx, donor, names)
		return checkCloseoutRead(names, hashes, got, err, closeoutInfoFingerprint)
	case closeoutReadDigest:
		got, err := s.b.Digest(ctx, donor, names, key.from, key.until)
		return checkCloseoutRead(names, hashes, got, err, closeoutDigestFingerprint)
	case closeoutReadSum:
		if backend, ok := s.b.(syncSumDigestBackend); ok {
			got, err := backend.SumDigest(ctx, donor, names, key.step, key.from, key.until)
			return checkCloseoutRead(names, hashes, got, err, closeoutDigestFingerprint)
		}
	case closeoutReadPoints:
		got, err := s.b.Fetch(ctx, donor, names, key.from, key.until)
		return checkCloseoutRead(names, hashes, got, err, closeoutPointsFingerprint)
	case closeoutReadExpiration:
		if backend, ok := s.b.(expirationEvidenceBackend); ok {
			got, err := backend.ExpirationEvidence(ctx, donor, names, false)
			return checkCloseoutRead(names, hashes, got, err, closeoutExpirationFingerprint)
		}
	}
	return fmt.Errorf("%w: unsupported donor read for %q", ErrSyncNotReady, names[0])
}

func checkCloseoutRead[T any](names []string, hashes map[string][sha256.Size]byte, got map[string]T, err error, fingerprint func(T) [sha256.Size]byte) error {
	if err != nil {
		return fmt.Errorf("%w: repeat donor read starting at %q: %v", ErrSyncNotReady, names[0], err)
	}
	for _, name := range names {
		if hashes[name] != closeoutFingerprint(got, name, fingerprint) {
			return closeoutEvidenceChanged(name)
		}
	}
	return nil
}

func closeoutEvidenceChanged(name string) error {
	return fmt.Errorf("%w: donor comparison input changed for named recheck of %q", ErrSyncNotReady, name)
}
