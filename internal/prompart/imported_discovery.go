package prompart

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

const (
	manifestName      = "block.json"
	inventoryTemp     = ".inventory-"
	maxInventoryBytes = 16 << 20
)

type importSpec struct {
	Version           int           `json:"version"`
	Tenant            string        `json:"tenant"`
	Block             string        `json:"block"`
	SourceBounds      sourceBounds  `json:"sourceBounds"`
	SourceMetaSHA256  v2part.Digest `json:"sourceMetaSHA256"`
	BatchSeries       uint64        `json:"batchSeries"`
	PartBytes         uint64        `json:"partBytes"`
	CompactSourceData bool          `json:"compactSourceData,omitempty"`
}

func (s importSpec) partVersion() string {
	if s.CompactSourceData {
		return compactSourceVersion
	}
	return localSourceVersion
}

type importedInventory struct {
	importSpec
	SourceSeries uint64          `json:"sourceSeries"`
	Parts        []inventoryPart `json:"parts"`
}

type inventorySpan struct {
	First uint64 `json:"first"` // Zero-based source postings ordinal.
	End   uint64 `json:"end"`   // Exclusive.
}

func (s inventorySpan) name() string { return fmt.Sprintf("part-%012d-%012d", s.First, s.End) }

func (s inventorySpan) valid(batch uint64) bool {
	return s.First < s.End && s.First/batch == (s.End-1)/batch
}

type inventoryPart struct {
	inventorySpan
	Descriptor   string `json:"descriptorSHA256"`
	Series       uint64 `json:"series"`
	Samples      uint64 `json:"samples"`
	Stale        uint64 `json:"stale"`
	SourceChunks uint64 `json:"sourceChunks"`
	Bytes        uint64 `json:"bytes"`
}

func (p inventoryPart) digest() (v2part.Digest, error) {
	var digest v2part.Digest
	n, err := hex.Decode(digest[:], []byte(p.Descriptor))
	if err != nil || n != len(digest) || digest == (v2part.Digest{}) || p.Descriptor != hex.EncodeToString(digest[:]) {
		return v2part.Digest{}, errors.New("invalid imported part descriptor digest")
	}
	return digest, nil
}

func readInventory(root *os.Root) (importedInventory, error) {
	raw, err := readInventoryFile(root, manifestName, maxInventoryBytes)
	if err != nil {
		return importedInventory{}, err
	}
	return parseInventory(raw)
}

func parseInventory(raw []byte) (importedInventory, error) {
	var m importedInventory
	if err := json.Unmarshal(raw, &m); err != nil {
		return m, fmt.Errorf("decode inventory: %w", err)
	}
	canonical, err := json.Marshal(m)
	if err != nil {
		return m, err
	}
	id, idErr := ulid.ParseStrict(m.Block)
	bounds := blockBounds{m.SourceBounds.MinTime, m.SourceBounds.MaxTime}
	if !bytes.Equal(raw, canonical) || m.Version != 1 || idErr != nil || id.String() != m.Block ||
		validateSourceTenant(m.Tenant) != nil || !bounds.valid() || m.BatchSeries == 0 || m.PartBytes == 0 ||
		m.SourceMetaSHA256 == (v2part.Digest{}) || m.Parts == nil {
		return m, errors.New("invalid imported block inventory")
	}
	var next uint64
	for _, part := range m.Parts {
		if part.First != next || !part.valid(m.BatchSeries) || part.Series > part.End-part.First ||
			part.Series > part.SourceChunks || part.Samples < part.Series || part.Stale > part.Samples ||
			part.Bytes == 0 || part.Bytes > m.PartBytes {
			return m, errors.New("invalid or discontinuous imported part range")
		}
		if _, err := part.digest(); err != nil {
			return m, err
		}
		next = part.End
	}
	if next != m.SourceSeries {
		return m, errors.New("inventory does not cover the complete source")
	}
	return m, nil
}

// SelectInventory reads exactly the parts named in a committed block
// inventory. It checks the complete inventory before returning any samples.
func SelectInventory(ctx context.Context, dir, tenant string, start, end int64, matchers ...*labels.Matcher) ([]RawSeries, error) {
	if err := validateSelect(tenant, start, end, matchers); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	m, err := readInventory(root)
	if err != nil {
		return nil, fmt.Errorf("read committed inventory: %w", err)
	}
	if m.Tenant != tenant {
		return nil, errors.New("inventory belongs to a different tenant")
	}
	if err := validateInventoryFiles(root, m); err != nil {
		return nil, err
	}
	var rows []storage.Series
	var order sourceRowOrder
	for _, entry := range m.Parts {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		digest, err := entry.digest()
		if err != nil {
			return nil, err
		}
		part, err := root.OpenRoot(entry.name())
		if err != nil {
			return nil, err
		}
		d, selected, err := selectPart(ctx, part, digest, tenant, start, end, matchers, &order)
		if err = errors.Join(err, part.Close()); err != nil {
			return nil, fmt.Errorf("select %s: %w", entry.name(), err)
		}
		if err := validateInventoryPart(root, m, entry, d); err != nil {
			return nil, err
		}
		rows = append(rows, selected...)
	}
	return mergeImportedSeries(ctx, []storage.SeriesSet{&importedSeriesSet{remaining: rows}})
}

func validateInventoryPart(root *os.Root, m importedInventory, entry inventoryPart, d partDescriptor) error {
	size, err := sealedSize(root, entry.name(), d)
	if err != nil {
		return err
	}
	return validateInventoryDescriptor(m, entry, d, size)
}

func validateInventoryDescriptor(m importedInventory, entry inventoryPart, d partDescriptor, size uint64) error {
	id := ulid.MustParse(m.Block) // parseInventory already checked the ID.
	if d.Version != m.partVersion() || d.Tenant != m.Tenant || d.Source.Stream != importStream ||
		d.Source.Incarnation != v2part.PartID(id) || d.SourceBounds != m.SourceBounds ||
		d.SourceRows > entry.End-entry.First || d.Series != entry.Series || d.Samples != entry.Samples ||
		d.Stale != entry.Stale || d.SourceChunks != entry.SourceChunks || size != entry.Bytes {
		return fmt.Errorf("part %s differs from inventory", entry.name())
	}
	return nil
}

func validateInventoryFiles(root *os.Root, m importedInventory) error {
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return err
	}
	names := make(map[string]bool, len(m.Parts))
	for _, p := range m.Parts {
		names[p.name()] = true
	}
	for _, entry := range entries {
		switch {
		case (entry.Name() == manifestName || entry.Name() == checkpointName) && entry.Type().IsRegular():
		case names[entry.Name()] && entry.IsDir():
			delete(names, entry.Name())
		default:
			return fmt.Errorf("unexpected file in committed inventory: %q", entry.Name())
		}
	}
	if len(names) != 0 {
		return errors.New("committed inventory is missing a part directory")
	}
	return nil
}

// resumeImport records the source identity and cap choices before building
// anything. A killed writer can leave only hidden stages and sealed ranges.
func resumeImport(root *os.Root, spec *importSpec, complete, preserveFormat bool) (map[uint64]inventorySpan, error) {
	saved, err := readInventoryFile(root, checkpointName, maxInventoryBytes)
	if err == nil && !complete && preserveFormat {
		var checkpoint importSpec
		if err := json.Unmarshal(saved, &checkpoint); err != nil {
			return nil, fmt.Errorf("read import checkpoint: %w", err)
		}
		spec.CompactSourceData = checkpoint.CompactSourceData
	}
	expected, marshalErr := json.Marshal(spec)
	if marshalErr != nil {
		return nil, marshalErr
	}
	switch {
	case err == nil:
		if !bytes.Equal(saved, expected) {
			return nil, errors.New("import checkpoint uses a different source or layout")
		}
	case !errors.Is(err, fs.ErrNotExist) || complete:
		return nil, fmt.Errorf("read import checkpoint: %w", err)
	}

	entries, listErr := fs.ReadDir(root.FS(), ".")
	if listErr != nil {
		return nil, listErr
	}
	parts := make(map[uint64]inventorySpan)
	var next uint64
	for _, entry := range entries {
		name := entry.Name()
		switch {
		case name == checkpointName || (complete && name == manifestName):
			continue
		case !complete && (strings.HasPrefix(name, stagingPrefix) || strings.HasPrefix(name, inventoryTemp)):
			if err := root.RemoveAll(name); err != nil {
				return nil, fmt.Errorf("remove incomplete stage %q: %w", name, err)
			}
			continue
		case err != nil || !entry.IsDir():
			return nil, fmt.Errorf("unexpected import checkpoint entry %q", name)
		}
		var span inventorySpan
		if _, err := fmt.Sscanf(name, "part-%d-%d", &span.First, &span.End); err != nil ||
			span.name() != name || !span.valid(spec.BatchSeries) || span.First < next ||
			span.First != next && span.First%spec.BatchSeries != 0 {
			return nil, fmt.Errorf("invalid sealed checkpoint range %q", name)
		}
		parts[span.First] = span
		next = span.End
	}
	if errors.Is(err, fs.ErrNotExist) {
		if err := writeInventoryFile(root, checkpointName, expected); err != nil {
			return nil, err
		}
		if err := syncDirectory(root); err != nil {
			return nil, err
		}
	}
	return parts, nil
}

func reuseImportedPart(ctx context.Context, root *os.Root, src sourceBlock, want partDescriptor, span inventorySpan, limit uint64, indexes importIndexes) (report ImportReport, err error) {
	part, err := root.OpenRoot(span.name())
	if err != nil {
		return ImportReport{}, err
	}
	defer part.Close()
	raw, err := readInventoryFile(part, descriptorName, maxDescriptorBytes)
	if err != nil {
		return ImportReport{}, err
	}
	digest := sha256.Sum256(raw)
	d, err := readPartDescriptor(bytes.NewReader(raw), digest)
	if err != nil {
		return ImportReport{}, err
	}
	size := uint64(len(raw)) + d.Files[0].Bytes + d.Files[1].Bytes
	if size > limit {
		return ImportReport{}, errors.New("sealed checkpoint part exceeds byte cap")
	}
	if err := src.openPartChunks(); err != nil {
		return report, err
	}
	defer func() { err = errors.Join(err, src.closePartChunks()) }()
	report, err = verifySealedPart(ctx, part, digest, src, want, size)
	if err = errors.Join(err, src.closePartChunks()); err != nil {
		return report, err
	}
	if src.indexFile != nil {
		dropSourceIndexPages(src.indexFile.Bytes())
	}
	err = indexes.prepare(ctx, part, digest)
	return report, err
}

func sealedSize(root *os.Root, name string, d partDescriptor) (uint64, error) {
	info, err := root.Stat(filepath.Join(name, descriptorName))
	if err != nil {
		return 0, err
	}
	return uint64(info.Size()) + d.Files[0].Bytes + d.Files[1].Bytes, nil
}

func readInventoryFile(root *os.Root, name string, limit int64) ([]byte, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > limit {
		return nil, fmt.Errorf("invalid inventory file %q", name)
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("inventory file %q exceeds size limit", name)
	}
	return data, nil
}

func writeInventoryFile(root *os.Root, name string, data []byte) error {
	tmp := inventoryTemp + rand.Text()
	f, err := root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer root.Remove(tmp)
	if _, err = f.Write(data); err == nil {
		err = filesync.File(f)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return root.Rename(tmp, name)
}
