package prompart

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

const dayMS = 24 * 60 * 60 * 1000

// SourceReport describes the raw series and chunks referenced by the block
// index, before applying tombstones. Times are milliseconds since the epoch.
type SourceReport struct {
	Tenant  string    `json:"tenant"`
	Block   ulid.ULID `json:"block"`
	MinTime int64     `json:"minTime"`
	MaxTime int64     `json:"maxTime"`
	Series  uint64    `json:"series"`
	Chunks  uint64    `json:"chunks"`
}

type blockBounds struct {
	min, max int64
}

// The importer partitions into days. Leave room at both ends for rounding
// timestamps to those boundaries without overflowing int64.
func (b blockBounds) valid() bool {
	return b.min < b.max && b.min >= math.MinInt64+dayMS && b.max <= math.MaxInt64-dayMS
}

func (b blockBounds) contains(m chunks.Meta) bool {
	// Chunk bounds are inclusive. The block's upper bound is exclusive.
	return b.min <= m.MinTime && m.MinTime <= m.MaxTime && m.MaxTime < b.max
}

func readSourceMeta(dir string) (ulid.ULID, blockBounds, error) {
	data, err := os.ReadFile(filepath.Join(dir, "meta.json"))
	if err != nil {
		return ulid.ULID{}, blockBounds{}, err
	}
	var meta struct {
		ULID    string `json:"ulid"`
		Version int    `json:"version"`
		MinTime *int64 `json:"minTime"`
		MaxTime *int64 `json:"maxTime"`
	}
	if err := json.Unmarshal(data, &meta); err != nil {
		return ulid.ULID{}, blockBounds{}, err
	}
	if meta.Version != 1 {
		return ulid.ULID{}, blockBounds{}, fmt.Errorf("unsupported TSDB block version %d", meta.Version)
	}
	id, err := ulid.ParseStrict(meta.ULID)
	if err != nil {
		return ulid.ULID{}, blockBounds{}, fmt.Errorf("block ULID: %w", err)
	}
	if id.String() != filepath.Base(dir) {
		return ulid.ULID{}, blockBounds{}, fmt.Errorf("block ULID %s does not match directory name", id)
	}
	if meta.MinTime == nil || meta.MaxTime == nil {
		return ulid.ULID{}, blockBounds{}, errors.New("missing block time bounds")
	}
	b := blockBounds{min: *meta.MinTime, max: *meta.MaxTime}
	if !b.valid() {
		return ulid.ULID{}, blockBounds{}, fmt.Errorf("invalid block time bounds [%d, %d)", b.min, b.max)
	}
	return id, b, nil
}

// VerifySourceBlock checks a closed Prometheus TSDB block in place. It
// validates the source metadata, index labels and chunk bounds and checks the
// referenced chunk checksums and tombstone file. It leaves sample decoding and
// tombstone application to the importer.
func VerifySourceBlock(ctx context.Context, dir, tenant string) (report SourceReport, err error) {
	if strings.TrimSpace(tenant) == "" || !utf8.ValidString(tenant) {
		return SourceReport{}, errors.New("tenant must be nonempty UTF-8")
	}
	if err := ctx.Err(); err != nil {
		return SourceReport{}, err
	}
	dir, err = filepath.Abs(dir)
	if err != nil {
		return SourceReport{}, fmt.Errorf("resolve block directory: %w", err)
	}
	id, bounds, err := readSourceMeta(dir)
	if err != nil {
		return SourceReport{}, fmt.Errorf("read meta.json: %w", err)
	}

	// Some Prometheus readers assume their inputs came from a TSDB writer.
	// Report a decoder panic as a verification failure for this block.
	defer func() {
		if p := recover(); p != nil {
			report = SourceReport{}
			err = fmt.Errorf("invalid TSDB data: %v", p)
		}
	}()

	ir, err := index.NewFileReader(filepath.Join(dir, "index"), index.DecodePostingsRaw)
	if err != nil {
		return SourceReport{}, fmt.Errorf("open index: %w", err)
	}
	defer ir.Close()
	cr, err := chunks.NewDirReader(filepath.Join(dir, "chunks"), nil)
	if err != nil {
		return SourceReport{}, fmt.Errorf("open chunks: %w", err)
	}
	defer cr.Close()
	deletions, _, err := tombstones.ReadTombstones(dir)
	if err != nil {
		return SourceReport{}, fmt.Errorf("read tombstones: %w", err)
	}
	defer deletions.Close()

	report = SourceReport{Tenant: tenant, Block: id, MinTime: bounds.min, MaxTime: bounds.max}
	err = scanSourceIndex(ctx, ir, tenant, bounds, func(s sourceSeries) error {
		for _, meta := range s.chunks {
			if err := ctx.Err(); err != nil {
				return err
			}
			if _, _, err := cr.ChunkOrIterable(meta); err != nil {
				return fmt.Errorf("read chunk %d: %w", meta.Ref, err)
			}
		}
		report.Series++
		report.Chunks += uint64(len(s.chunks))
		return nil
	})
	if err != nil {
		return SourceReport{}, err
	}
	return report, nil
}

type sourceSeries struct {
	ref    storage.SeriesRef
	labels []prom.Label
	id     v2part.ID
	chunks []chunks.Meta
}

// scanSourceIndex visits the index's all-series postings in on-disk order.
// The label and chunk slices are borrowed until visit returns.
func scanSourceIndex(ctx context.Context, ir *index.Reader, tenant string, bounds blockBounds, visit func(sourceSeries) error) error {
	name, value := index.AllPostingsKey()
	postings, err := ir.Postings(ctx, name, value)
	if err != nil {
		return fmt.Errorf("read all-series postings: %w", err)
	}
	builder := labels.NewScratchBuilder(32)
	var ls labels.Labels
	var metas []chunks.Meta
	var seriesLabels []prom.Label
	var identity []byte
	for postings.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		ref := postings.At()
		if err := ir.Series(ref, &builder, &metas); err != nil {
			return fmt.Errorf("series %d: %w", ref, err)
		}
		clear(seriesLabels)
		seriesLabels = seriesLabels[:0]
		builder.Overwrite(&ls)
		metric, err := readSourceLabels(ls, &seriesLabels)
		if err != nil {
			return fmt.Errorf("series %d: %w", ref, err)
		}
		identity = prom.AppendValidatedName(identity[:0], tenant, metric, seriesLabels)
		if len(identity) > v2part.MaxNameBytes {
			return fmt.Errorf("series %d: canonical identity exceeds %d bytes", ref, v2part.MaxNameBytes)
		}

		for i, m := range metas {
			if !bounds.contains(m) {
				return fmt.Errorf("series %d: chunk %d has bounds [%d, %d] outside block [%d, %d)",
					ref, m.Ref, m.MinTime, m.MaxTime, bounds.min, bounds.max)
			}
			if i > 0 && m.MinTime <= metas[i-1].MaxTime {
				return fmt.Errorf("series %d: chunk %d overlaps or precedes the previous chunk", ref, m.Ref)
			}
		}
		if err := visit(sourceSeries{ref: ref, labels: seriesLabels, id: v2part.ID(identity), chunks: metas}); err != nil {
			return fmt.Errorf("series %d: %w", ref, err)
		}
	}
	if err := postings.Err(); err != nil {
		return fmt.Errorf("scan all-series postings: %w", err)
	}
	return ctx.Err()
}

func readSourceLabels(ls labels.Labels, dst *[]prom.Label) (string, error) {
	var metric, prev string
	err := ls.Validate(func(l labels.Label) error {
		switch {
		case l.Name == "":
			return errors.New("empty label name")
		case !utf8.ValidString(l.Name):
			return errors.New("invalid UTF-8 in label name")
		case !utf8.ValidString(l.Value):
			return errors.New("invalid UTF-8 in label value")
		case l.Name == prev:
			return fmt.Errorf("duplicate label name %q", l.Name)
		case l.Name < prev:
			return fmt.Errorf("label names out of order: %q follows %q", l.Name, prev)
		}
		prev = l.Name
		if l.Name == prom.NameLabel {
			metric = l.Value
		}
		*dst = append(*dst, prom.Label{Name: l.Name, Value: l.Value})
		return nil
	})
	return metric, err
}
