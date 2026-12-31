package prompart

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"path/filepath"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const (
	localFloatVersion    = "prom-part-local-float-v1"
	localNativeVersion   = "prom-part-local-native-v1"
	localSourceVersion   = "prom-part-local-source-v1"
	compactSourceVersion = "prom-part-local-source-v2"
	intakeGroup          = "prometheus"
	importStream         = "tsdb-block"
	descriptorName       = "descriptor.json"
	dataName             = "data.part"
	indexName            = "index.bin"
	maxDescriptorBytes   = 1 << 20
)

type blob struct {
	Name   string
	Bytes  uint64
	SHA256 v2part.Digest
}

type partDescriptor struct {
	Version      string
	TimeUnit     string
	Tenant       string
	Group        string
	Part         v2part.PartID
	Source       v2part.Provenance
	SourceBounds sourceBounds
	MinMS, MaxMS int64 // Inclusive when Series is nonzero.
	Series       uint64
	Samples      uint64
	Stale        uint64
	Files        [2]blob
	DataRawBytes uint64 `json:",omitempty"`
	SourceRows   uint64 `json:",omitempty"`
	SourceChunks uint64 `json:",omitempty"`
	FrameTable   *blob  `json:",omitempty"`
}

type sourceBounds struct {
	MinTime int64
	MaxTime int64 // Exclusive.
}

func (d partDescriptor) dataMagic() string {
	switch d.Version {
	case localSourceVersion:
		return sourceDataMagic
	case compactSourceVersion:
		return compactSourceDataMagic
	case localNativeVersion:
		return rawDataMagic
	default:
		return floatDataMagic
	}
}

func (d *partDescriptor) isSource() bool {
	return d.Version == localSourceVersion || d.Version == compactSourceVersion
}

func (d partDescriptor) blockBounds() blockBounds {
	return blockBounds{min: d.SourceBounds.MinTime, max: d.SourceBounds.MaxTime}
}

func (d partDescriptor) identity() (v2part.PartID, error) {
	d.Part = v2part.PartID{}
	b, err := json.Marshal(d)
	if err != nil {
		return v2part.PartID{}, err
	}
	sum := sha256.Sum256(b)
	return v2part.PartID(sum[:16]), nil
}

func (d *partDescriptor) seal() ([]byte, error) {
	id, err := d.identity()
	if err != nil {
		return nil, err
	}
	d.Part = id
	b, err := json.MarshalIndent(d, "", "  ")
	if err != nil {
		return nil, err
	}
	if len(b) >= maxDescriptorBytes {
		return nil, errors.New("sealed descriptor too large")
	}
	return append(b, '\n'), nil
}

func readPartDescriptor(r io.Reader, want v2part.Digest) (partDescriptor, error) {
	b, err := io.ReadAll(io.LimitReader(r, maxDescriptorBytes+1))
	if err != nil {
		return partDescriptor{}, err
	}
	if len(b) > maxDescriptorBytes || sha256.Sum256(b) != want {
		return partDescriptor{}, errors.New("sealed descriptor digest mismatch")
	}
	return parsePartDescriptor(b)
}

// parsePartDescriptor parses bytes whose digest was already verified.
func parsePartDescriptor(b []byte) (partDescriptor, error) {
	var d partDescriptor
	if err := json.Unmarshal(b, &d); err != nil {
		return d, err
	}
	if err := d.validate(); err != nil {
		return d, err
	}
	canonical, err := d.seal()
	if err != nil {
		return d, err
	}
	if !bytes.Equal(b, canonical) {
		return d, errors.New("noncanonical sealed descriptor")
	}
	return d, nil
}

func (d partDescriptor) validSource() bool {
	s := d.Source
	if s.Stream == floatIntakeStream || s.Stream == floatArchiveStream {
		return d.Version == compactSourceVersion && s.Incarnation != (v2part.PartID{}) &&
			s.MinOrder != 0 && s.MinOrder <= s.MaxOrder && s.Seq == s.MaxOrder
	}
	return s.Stream == importStream && s.Seq == 1 && s.MinOrder == 1 && s.MaxOrder == 1
}

func (d partDescriptor) validate() error {
	bounds := d.blockBounds()
	if d.TimeUnit != "ms" || validateSourceTenant(d.Tenant) != nil ||
		d.Group != intakeGroup || !bounds.valid() ||
		!d.validSource() ||
		d.Samples < d.Series || d.Stale > d.Samples {
		return errors.New("invalid sealed Prometheus part descriptor")
	}
	if d.isSource() {
		if d.Series > d.SourceRows || d.SourceRows > d.SourceChunks {
			return errors.New("invalid sealed source row and chunk counts")
		}
	} else if d.SourceRows != 0 || d.SourceChunks != 0 {
		return errors.New("unexpected source row or chunk counts")
	}
	switch d.Version {
	case localFloatVersion:
		if d.DataRawBytes != 0 {
			return errors.New("unexpected raw data length for fixed-width part")
		}
	case localNativeVersion, localSourceVersion, compactSourceVersion:
		if d.DataRawBytes < uint64(len(rawDataMagic)) || d.DataRawBytes >= math.MaxInt64 {
			return errors.New("invalid raw data length for native part")
		}
	default:
		return fmt.Errorf("unsupported local part version %q", d.Version)
	}
	if d.Series == 0 {
		if d.Samples != 0 || d.MinMS != 0 || d.MaxMS != 0 {
			return errors.New("empty part has sample coverage")
		}
	} else if d.MinMS < bounds.min || d.MinMS > d.MaxMS || d.MaxMS >= bounds.max {
		return errors.New("part coverage outside source block")
	}
	for i, name := range [...]string{dataName, indexName} {
		f := d.Files[i]
		// The format has a fixed relative inventory. Reject traversal,
		// alternate spellings and any extra names before opening objects.
		if f.Name != name || f.Bytes == 0 || f.Bytes >= math.MaxInt64 ||
			f.SHA256 == (v2part.Digest{}) {
			return fmt.Errorf("invalid sealed %s reference", name)
		}
	}
	if f := d.FrameTable; f != nil &&
		(!d.isSource() || f.Name != s3FrameTableName ||
			f.Bytes == 0 || f.Bytes > maxS3FrameTableBytes || f.SHA256 == (v2part.Digest{})) {
		return errors.New("invalid sealed frame table reference")
	}
	return nil
}

// A destination names one child of an already existing parent directory.
func validPartName(name string) bool {
	return name != "." && filepath.IsLocal(name) && filepath.Base(name) == name
}
