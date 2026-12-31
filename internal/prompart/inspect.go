package prompart

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// ImportedPartFile is the observed physical fingerprint of a committed blob.
type ImportedPartFile struct {
	Name   string
	Bytes  uint64
	SHA256 v2part.Digest
}

// InspectedImportedPart holds the identity and digest audit of one block part.
// A part error leaves other entries in the same manifest available to inspect.
type InspectedImportedPart struct {
	Name             string
	Group            string
	ID               v2part.PartID
	Source           v2part.Provenance
	Encoding         string
	DescriptorDigest v2part.Digest
	Files            []ImportedPartFile
	Err              error
}

// InspectImportedBlock checks the canonical manifest, each referenced descriptor
// and each immutable data/index digest. It opens no index cache or receipt store.
// The manifest selects the active parts in this committed block directory.
func InspectImportedBlock(ctx context.Context, root *os.Root) ([]InspectedImportedPart, error) {
	m, err := readInventory(root)
	if err != nil {
		return nil, err
	}
	out := make([]InspectedImportedPart, 0, len(m.Parts))
	for _, entry := range m.Parts {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		part, err := inspectImportedPart(ctx, root, m, entry)
		part.Err = err
		out = append(out, part)
	}
	return out, ctx.Err()
}

func inspectImportedPart(ctx context.Context, root *os.Root, m importedInventory, entry inventoryPart) (p InspectedImportedPart, err error) {
	p.Name = entry.name()
	info, err := root.Lstat(p.Name)
	if err != nil {
		return p, err
	}
	if !info.IsDir() {
		return p, errors.New("committed part is not a directory")
	}
	part, err := root.OpenRoot(p.Name)
	if err != nil {
		return p, err
	}
	defer func() { err = errors.Join(err, part.Close()) }()
	digest, err := entry.digest()
	if err != nil {
		return p, err
	}
	raw, err := readInventoryFile(part, descriptorName, maxDescriptorBytes)
	if err != nil {
		return p, err
	}
	d, err := readPartDescriptor(bytes.NewReader(raw), digest)
	if err != nil {
		return p, err
	}
	size := uint64(len(raw)) + d.Files[0].Bytes + d.Files[1].Bytes
	if err := validateInventoryDescriptor(m, entry, d, size); err != nil {
		return p, err
	}
	p.Group, p.ID, p.Source, p.Encoding = d.Group, d.Part, d.Source, d.Version
	p.DescriptorDigest = digest
	p.Files = append(p.Files, ImportedPartFile{descriptorName, uint64(len(raw)), digest})

	for _, blob := range d.Files {
		info, e := part.Lstat(blob.Name)
		if e != nil {
			err = errors.Join(err, e)
			continue
		}
		if !info.Mode().IsRegular() {
			err = errors.Join(err, fmt.Errorf("%s is not a regular file", blob.Name))
			continue
		}
		n, sum, e := v2part.FingerprintFile(ctx, part, blob.Name)
		if e != nil {
			err = errors.Join(err, e)
			continue
		}
		p.Files = append(p.Files, ImportedPartFile{blob.Name, n, sum})
		if n != blob.Bytes || sum != blob.SHA256 {
			err = errors.Join(err, fmt.Errorf("%s: %w", blob.Name, v2part.ErrDigestMismatch))
		}
	}
	return p, err
}
