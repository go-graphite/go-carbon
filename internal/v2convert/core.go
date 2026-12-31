package v2convert

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

const coreRecordFormat = "gcp3-materialized-sealrollup-v2"

// Live seals partition by UTC calendar month; zero is the pre-partition layout.
func validPartition(p int64) bool { return p == 0 || v2core.RollupMonthPartition(p) == p }

// canonicalEnvelope removes encoding differences between JSON, full binary,
// and dense envelopes before computing the logical receipt.
func canonicalEnvelope(k v2part.Key, value []byte) ([]byte, error) {
	m, err := v2core.DecodeRollupMetadata(k.Metric, k.Group, value)
	if err != nil {
		return nil, errors.New("invalid core metadata")
	}
	return v2core.AppendRollupMetadata(nil, m), nil
}

// expandCoreRecords accepts only materialized GCP3 keys. Dense input uses the
// same logical singleton stream as source tables that stored one slot per key.
func expandCoreRecords(e Entry, emit func(Record) error) error {
	k, err := v2part.Decode(e.Key)
	if err != nil {
		return err
	}
	if !validPartition(k.Partition) || e.Trailer>>8 != 0 || (k.Archive != v2part.MetadataArchive && k.Ordinal != 0) {
		return errors.New("unsupported materialized source key/sequence")
	}
	if k.Archive == v2part.MetadataArchive {
		value, err := canonicalEnvelope(k, e.Value)
		if err != nil {
			return err
		}
		return emit(Record{Key: e.Key, Value: value})
	}
	envelope, run, err := v2part.SplitHeader(e.Value)
	if err != nil {
		return err
	}
	emitKey := func(k v2part.Key, value []byte) error {
		key, err := v2part.Encode(k)
		if err != nil {
			return err
		}
		return emit(Record{Key: key, Value: value})
	}
	if err := v2part.ExpandRun(k, run, emitKey); err != nil {
		return err
	}
	if envelope == nil {
		return nil
	}
	k = v2part.EnvelopeKey(k)
	value, err := canonicalEnvelope(k, envelope)
	if err != nil {
		return err
	}
	return emitKey(k, value)
}

// CoreWriter uses the common dense part writer and verifies through its reader.
// Source must identify the original ordering stream, never this conversion run.
type CoreWriter struct{ Source v2part.Provenance }

func (cw CoreWriter) Format() string {
	// Resume identity must include immutable producer provenance, not just codec.
	identity := sha256.Sum256(append(cw.Source.Incarnation[:], []byte(cw.Source.Stream)...))
	return fmt.Sprintf("%s-sst-v1:%x", v2part.DenseEncoding, identity)
}
func (cw CoreWriter) Write(ctx context.Context, dir string, rows []Record) ([]string, error) {
	slices.SortFunc(rows, compareRecords)
	type scope struct {
		group     v2part.Group
		partition int64
		part      v2part.PartID
	}
	var scopes []scope
	files := map[scope][]v2core.KV{}
	for i, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if i > 0 && bytes.Equal(rows[i-1].Key, row.Key) {
			return nil, errors.New("duplicate materialized key")
		}
		k, err := v2part.Decode(row.Key)
		if err != nil {
			return nil, fmt.Errorf("source is not current core GCP3: %w", err)
		}
		if !validPartition(k.Partition) {
			return nil, errors.New("unsupported core rollup partition")
		}
		if k.Archive == v2part.MetadataArchive {
			if _, err := v2core.DecodeRollupMetadata(k.Metric, k.Group, row.Value); err != nil {
				return nil, errors.New("invalid core metadata")
			}
		} else if _, err := sealrollup.DecodeRecord(int(k.Archive), k.BlockStart, row.Value); err != nil {
			return nil, err
		}
		id := scope{k.Group, k.Partition, k.Part}
		if _, ok := files[id]; !ok {
			scopes = append(scopes, id)
		}
		files[id] = append(files[id], v2core.KV{Key: row.Key, Value: row.Value})
	}
	var paths []string
	for _, id := range scopes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		name := fmt.Sprintf("part-%06d.sst", len(paths))
		path := filepath.Join(dir, name)
		d, err := v2core.WriteDenseRollupPart(path, files[id], cw.Source)
		if err != nil {
			return nil, err
		}
		name = fmt.Sprintf("%x.sst", d.SHA256)
		if err = os.Rename(path, filepath.Join(dir, name)); err != nil {
			return nil, err
		}
		b, err := d.MarshalBinary()
		if err != nil {
			return nil, err
		}
		desc := name + ".descriptor"
		if err := writeSynced(filepath.Join(dir, desc), b); err != nil {
			return nil, err
		}
		paths = append(paths, name, desc)
	}
	return paths, nil
}
func (CoreWriter) Read(ctx context.Context, path string, fn func(Record) error) error {
	if strings.HasSuffix(path, ".descriptor") {
		b, e := os.ReadFile(path)
		if e != nil {
			return e
		}
		_, e = v2part.ParseDescriptor(b)
		return e
	}
	b, e := os.ReadFile(path + ".descriptor")
	if e != nil {
		return e
	}
	d, e := v2part.ParseDescriptor(b)
	if e != nil {
		return e
	}
	return v2part.ReadExpanded(ctx, path, &d, func(k v2part.Key, value []byte) error {
		key, e := v2part.Encode(k)
		if e != nil {
			return e
		}
		return fn(Record{Key: key, Value: value})
	})
}

// sameValue reports whether two stored values of key hold the same logical
// record. Dense parts store envelopes without the definition, so envelopes
// compare decoded, definition bytes included.
func sameValue(key, a, b []byte) bool {
	if bytes.Equal(a, b) {
		return true
	}
	k, err := v2part.Decode(key)
	if err != nil || k.Archive != v2part.MetadataArchive {
		return false
	}
	x, errA := v2core.DecodeRollupMetadata(k.Metric, k.Group, a)
	y, errB := v2core.DecodeRollupMetadata(k.Metric, k.Group, b)
	return errA == nil && errB == nil && reflect.DeepEqual(x, y)
}
