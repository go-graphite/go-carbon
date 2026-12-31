package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"slices"
	"strings"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prompart"
)

const (
	inventoryGCP3       = "gcp3"
	inventoryPrometheus = "prom-import"
	statusUnavailable   = "unavailable"
	statusVerified      = "verified"
	statusComputed      = "computed"
	statusMismatch      = "mismatch"
)

type partsReport struct {
	Version int              `json:"version"`
	Format  string           `json:"format"`
	Bytes   uint64           `json:"bytes"`
	Parts   []inventoryPart  `json:"parts"`
	Issues  []inventoryIssue `json:"issues"`
}

type inventoryPart struct {
	Name             string               `json:"name"`
	Identity         *inventoryIdentity   `json:"identity"`
	Provenance       *inventoryProvenance `json:"provenance"`
	Encoding         string               `json:"encoding,omitempty"`
	TableFormat      string               `json:"tableFormat,omitempty"`
	DescriptorDigest string               `json:"descriptorDigest,omitempty"`
	DigestStatus     string               `json:"digestStatus"`
	Files            []inventoryFile      `json:"files"`
}

type inventoryIdentity struct {
	Group     string  `json:"group"`
	VShard    *uint16 `json:"vshard,omitempty"`
	Partition *int64  `json:"partition,omitempty"`
	ID        string  `json:"id"`
}

type inventoryProvenance struct {
	Incarnation string `json:"incarnation"`
	Stream      string `json:"stream"`
	MinOrder    uint64 `json:"minOrder"`
	MaxOrder    uint64 `json:"maxOrder"`
	Sequence    uint64 `json:"sequence,omitempty"`
}

func provenance(s v2part.Provenance) *inventoryProvenance {
	return &inventoryProvenance{hex.EncodeToString(s.Incarnation[:]), s.Stream, s.MinOrder, s.MaxOrder, s.Seq}
}

type inventoryFile struct {
	Name   string `json:"name"`
	Bytes  uint64 `json:"bytes"`
	SHA256 string `json:"sha256"`
}

type inventoryIssue struct {
	Code    string `json:"code"`
	Name    string `json:"name,omitempty"`
	Other   string `json:"other,omitempty"`
	Message string `json:"message"`
}

func (r *partsReport) addIssue(code, name string, err error) {
	r.Issues = append(r.Issues, inventoryIssue{Code: code, Name: name, Message: err.Error()})
}

func newPartReport(name string) inventoryPart {
	return inventoryPart{Name: name, DigestStatus: statusUnavailable, Files: []inventoryFile{}}
}

func (r *partsReport) finish() {
	// The identity includes scope, so a UUID reused across different shards
	// or partitions does not look like a duplicated file.
	type identity struct {
		group, id string
		vshard    uint16
		partition int64
	}
	seen := make(map[identity]string, len(r.Parts))
	for _, part := range r.Parts {
		for _, file := range part.Files {
			r.Bytes += file.Bytes
		}
		if part.Identity == nil {
			continue
		}
		i := part.Identity
		key := identity{group: i.Group, id: i.ID}
		if i.VShard != nil {
			key.vshard, key.partition = *i.VShard, *i.Partition
		}
		if first, duplicate := seen[key]; duplicate {
			r.Issues = append(r.Issues, inventoryIssue{Code: "duplicate_part", Name: part.Name, Other: first, Message: "duplicate scoped part identity"})
		} else {
			seen[key] = part.Name
		}
	}
}

func inventoryParts(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("inventory parts", flag.ContinueOnError)
	dir := flags.String("dir", "", "offline part directory or committed block import")
	native := flags.String("native-root", "", "offline native owner root")
	format := flags.String("format", inventoryGCP3, "gcp3 or prom-import")
	legacy := flags.Bool("allow-legacy", false, "accept GCP3 SSTs without descriptor sidecars")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || (*dir == "") == (*native == "") ||
		(*format != inventoryGCP3 && *format != inventoryPrometheus) ||
		(*legacy && *format != inventoryGCP3) || (*native != "" && (*format != inventoryGCP3 || *legacy)) {
		return errors.New("usage: storectl inventory parts -dir DIR [-format gcp3|prom-import] [-allow-legacy] or -native-root DIR")
	}
	r := partsReport{Version: 1, Format: *format, Parts: []inventoryPart{}, Issues: []inventoryIssue{}}
	if *native != "" {
		if err := r.scanNative(ctx, *native); err != nil {
			r.addIssue("inventory_unavailable", "", err)
		}
	} else {
		root, err := os.OpenRoot(*dir)
		if err != nil {
			r.addIssue("inventory_unavailable", "", err)
		} else {
			if *format == inventoryGCP3 {
				r.scanGCP3(ctx, root, *legacy)
			} else {
				r.scanImport(ctx, root)
			}
			if err := root.Close(); err != nil {
				r.addIssue("inventory_unavailable", "", err)
			}
		}
	}
	if len(r.Parts) == 0 && len(r.Issues) == 0 {
		r.addIssue("empty_inventory", "", errors.New("no parts found"))
	}
	r.finish()
	if err := json.NewEncoder(out).Encode(r); err != nil {
		return err
	}
	if len(r.Issues) != 0 {
		return fmt.Errorf("part inventory found %d issue(s)", len(r.Issues))
	}
	return nil
}

func (r *partsReport) scanNative(ctx context.Context, path string) (err error) {
	owner, err := v2core.OpenReadOnly(ctx, path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, owner.Close()) }()
	snap, err := owner.Snapshot()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, snap.Close()) }()
	parts, err := snap.Parts()
	if err != nil {
		return err
	}
	for _, part := range parts {
		p := newPartReport(part.Name)
		p.setScope(part.Scope)
		p.Encoding, p.TableFormat = part.Encoding, part.Format
		p.Provenance = provenance(part.Source)
		p.DescriptorDigest = hex.EncodeToString(part.Descriptor[:])
		p.DigestStatus = statusVerified
		p.Files = append(p.Files, inventoryFile{part.Name, part.Bytes, hex.EncodeToString(part.SHA256[:])})
		r.Parts = append(r.Parts, p)
	}
	return nil
}

func (r *partsReport) scanGCP3(ctx context.Context, root *os.Root, legacy bool) {
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		r.addIssue("inventory_unavailable", "", err)
		return
	}
	files := make(map[string]fs.DirEntry)
	names := make(map[string]struct{})
	for _, entry := range entries {
		name, _ := strings.CutSuffix(entry.Name(), ".descriptor")
		if strings.HasSuffix(name, ".sst") {
			files[entry.Name()] = entry
			names[name] = struct{}{}
		}
	}
	ordered := make([]string, 0, len(names))
	for name := range names {
		ordered = append(ordered, name)
	}
	slices.Sort(ordered)
	for _, name := range ordered {
		if err := ctx.Err(); err != nil {
			r.addIssue("inventory_unavailable", "", err)
			return
		}
		r.Parts = append(r.Parts, r.inspectSST(ctx, root, name, files[name], files[name+".descriptor"], legacy))
	}
}

func (r *partsReport) inspectSST(ctx context.Context, root *os.Root, name string, sst, descriptor fs.DirEntry, legacy bool) inventoryPart {
	p := newPartReport(name)
	if sst == nil {
		r.addIssue("missing_part", name, errors.New("descriptor has no SST"))
	}
	var expected *v2part.Descriptor
	if descriptor != nil {
		d, digest, err := readNativeDescriptor(root, descriptor)
		if err != nil {
			r.addIssue("invalid_descriptor", name, err)
			return p
		}
		expected = &d
		p.setScope(d.Scope)
		p.Encoding, p.Provenance = d.Encoding, provenance(d.Source)
		p.DescriptorDigest = hex.EncodeToString(digest[:])
	} else if !legacy {
		r.addIssue("missing_descriptor", name, errors.New("SST has no descriptor"))
		return p
	}
	if sst == nil {
		return p
	}
	if !sst.Type().IsRegular() {
		r.addIssue("invalid_part", name, errors.New("SST is not a regular file"))
		return p
	}
	h, err := v2part.Inspect(ctx, root, name, expected)
	if h.SHA256 != (v2part.Digest{}) {
		p.Files = append(p.Files, inventoryFile{name, h.Bytes, hex.EncodeToString(h.SHA256[:])})
	}
	if err != nil {
		code := "invalid_part"
		if errors.Is(err, v2part.ErrDigestMismatch) {
			code, p.DigestStatus = "digest_mismatch", statusMismatch
		} else if errors.Is(err, fs.ErrNotExist) {
			code = "missing_part"
		}
		r.addIssue(code, name, err)
		return p
	}
	p.TableFormat = h.Format
	p.DigestStatus = statusVerified
	if expected == nil {
		p.DigestStatus = statusComputed
		p.setScope(h.Scope)
	}
	return p
}

func (p *inventoryPart) setScope(s v2part.Scope) {
	p.Identity = &inventoryIdentity{Group: string(s.Group), VShard: &s.VShard, Partition: &s.Partition, ID: hex.EncodeToString(s.Part[:])}
}

func readNativeDescriptor(root *os.Root, entry fs.DirEntry) (v2part.Descriptor, v2part.Digest, error) {
	if !entry.Type().IsRegular() {
		return v2part.Descriptor{}, v2part.Digest{}, errors.New("descriptor is not a regular file")
	}
	f, err := root.Open(entry.Name())
	if err != nil {
		return v2part.Descriptor{}, v2part.Digest{}, err
	}
	b, err := io.ReadAll(io.LimitReader(f, v2part.MaxDescriptorBytes+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return v2part.Descriptor{}, v2part.Digest{}, err
	}
	d, err := v2part.ParseDescriptor(b)
	if err != nil {
		return v2part.Descriptor{}, v2part.Digest{}, err
	}
	digest, err := d.Digest()
	return d, digest, err
}

func (r *partsReport) scanImport(ctx context.Context, root *os.Root) {
	parts, err := prompart.InspectImportedBlock(ctx, root)
	for _, part := range parts {
		p := newPartReport(part.Name)
		if part.ID != (v2part.PartID{}) {
			p.Identity = &inventoryIdentity{Group: part.Group, ID: hex.EncodeToString(part.ID[:])}
			p.Provenance = provenance(part.Source)
			p.Encoding = part.Encoding
			p.DescriptorDigest = hex.EncodeToString(part.DescriptorDigest[:])
		}
		for _, f := range part.Files {
			p.Files = append(p.Files, inventoryFile{f.Name, f.Bytes, hex.EncodeToString(f.SHA256[:])})
		}
		if part.Err == nil {
			p.DigestStatus = statusVerified
		} else {
			code := "invalid_part"
			if errors.Is(part.Err, v2part.ErrDigestMismatch) {
				code, p.DigestStatus = "digest_mismatch", statusMismatch
			} else if errors.Is(part.Err, fs.ErrNotExist) {
				code = "missing_part"
			}
			r.addIssue(code, p.Name, part.Err)
		}
		r.Parts = append(r.Parts, p)
	}
	if err != nil {
		r.addIssue("invalid_inventory", "", err)
	}
}
