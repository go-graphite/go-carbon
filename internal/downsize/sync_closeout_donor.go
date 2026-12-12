package downsize

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/cockroachdb/pebble"
)

// The compact parent frontier stores the all-holder hash. A donor-only hash
// cannot be recovered from it. Legacy adoption receipts can independently
// carry donor stamps, so index those when present. Keep the index off-heap
// since legacy receipts can cover the entire catalog.
type closeoutDonorStamps struct {
	dir string
	db  *pebble.DB
}

func loadCloseoutDonorStamps(ctx context.Context, parent string, round int) (_ *closeoutDonorStamps, err error) {
	file, err := os.Open(filepath.Join(parent, "sync.jsonl"))
	if err != nil {
		return nil, err
	}
	defer file.Close()

	stamps := &closeoutDonorStamps{}
	defer func() {
		if err != nil {
			stamps.close()
		}
	}()
	scan := bufio.NewScanner(file)
	scan.Buffer(make([]byte, 1<<20), 64<<20)
	for scan.Scan() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !bytes.Contains(scan.Bytes(), []byte(`"legacy_donor_proofs"`)) {
			continue
		}
		var row syncRow
		if err := json.Unmarshal(scan.Bytes(), &row); err != nil {
			return nil, fmt.Errorf("read saved donor stamps: %w", err)
		}
		if row.Kind != "verified" || row.Round <= 0 || row.Round > round || len(row.LegacyDonorProofs) == 0 {
			continue
		}
		if stamps.db == nil {
			stamps.dir, err = os.MkdirTemp("", "storectl-closeout-donor-")
			if err != nil {
				return nil, err
			}
			stamps.db, err = pebble.Open(stamps.dir, &pebble.Options{DisableWAL: true})
			if err != nil {
				return nil, err
			}
		}
		if err := stamps.add(row.LegacyDonorProofs); err != nil {
			return nil, err
		}
	}
	return stamps, scan.Err()
}

func (s *closeoutDonorStamps) add(saved map[string]string) error {
	batch := s.db.NewBatch()
	defer batch.Close()
	for name, stamp := range saved {
		var proof syncProof
		n, err := hex.Decode(proof[:], []byte(stamp))
		if err != nil || n != len(proof) || proof == (syncProof{}) {
			return fmt.Errorf("invalid saved donor stamp for %q", name)
		}
		if err := batch.Set([]byte(name), proof[:], nil); err != nil {
			return err
		}
	}
	return batch.Commit(pebble.NoSync)
}

func (s *closeoutDonorStamps) check(name string, current syncProof) error {
	if s == nil || s.db == nil {
		return nil
	}
	saved, closeValue, err := s.db.Get([]byte(name))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	defer closeValue.Close()
	if !bytes.Equal(saved, current[:]) {
		return fmt.Errorf("%w: donor stamp for %q differs from its saved donor stamp", ErrSyncNotReady, name)
	}
	return nil
}

func (s *closeoutDonorStamps) close() error {
	var err error
	if s.db != nil {
		err = s.db.Close()
	}
	if s.dir != "" {
		err = errors.Join(err, os.RemoveAll(s.dir))
	}
	return err
}
