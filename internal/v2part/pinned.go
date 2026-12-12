package v2part

import (
	"context"
	"errors"
	"io"
	"os"
)

// PinnedPart retains a verified immutable SST independently of its pathname.
// The owner must wait for all readers before closing it.
type PinnedPart struct {
	file *os.File
	desc Descriptor
	head Header
}

type borrowedPartFile struct{ *os.File }

func (borrowedPartFile) Close() error { return nil }

// Pin verifies the descriptor, complete file digest and physical SST bounds.
// Subsequent readers scan the same inode using positional reads or a mapping.
func Pin(ctx context.Context, root *os.Root, name string, d Descriptor) (_ *PinnedPart, err error) {
	if err := d.Validate(); err != nil {
		return nil, err
	}
	st, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() {
		return nil, errors.New("pinned part must be a regular file")
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, f.Close())
		}
	}()
	n, sum, err := fingerprint(ctx, f)
	if err != nil {
		return nil, err
	}
	if n != d.Bytes || sum != d.SHA256 {
		return nil, ErrDigestMismatch
	}
	head, err := inspectFile(ctx, borrowedPartFile{f}, Header{Bytes: n, SHA256: sum}, &d, ReadPortable, nil)
	if err != nil {
		return nil, err
	}
	return &PinnedPart{file: f, desc: d, head: head}, nil
}

// Header reports the verified physical file inventory.
func (p *PinnedPart) Header() Header { return p.head }

// Scan visits logical rows, expanding dense runs through the portable part
// decoder. Callback bytes are valid only until the callback returns.
func (p *PinnedPart) Scan(ctx context.Context, visit func(Row) error) error {
	if visit == nil {
		return errors.New("part scan requires a row visitor")
	}
	return p.ScanArchive(ctx, func(row ArchiveRow) error { return visit(row.Row) })
}

// ScanArchive exposes the replay marker when merging with another L0 view.
// Callback bytes are valid only until the callback returns.
func (p *PinnedPart) ScanArchive(ctx context.Context, visit func(ArchiveRow) error) error {
	if visit == nil {
		return errors.New("part scan requires a row visitor")
	}
	mode := ReadPortable
	decode := func(_ Key, row Row) error { return visit(ArchiveRow{Row: row}) }
	if p.desc.Encoding == DenseEncoding {
		mode = ReadAuto
		decode = denseVisitor(ctx, visit)
	}
	head := Header{Bytes: p.head.Bytes, SHA256: p.head.SHA256}
	_, err := inspectFile(ctx, borrowedPartFile{p.file}, head, &p.desc, mode, decode)
	return err
}

// CopyTo reads the exact encoded bytes through the retained descriptor.
func (p *PinnedPart) CopyTo(ctx context.Context, dst io.Writer) error {
	reader := io.NewSectionReader(p.file, 0, int64(p.head.Bytes))
	buf := make([]byte, 128<<10)
	var remaining = int64(p.head.Bytes)
	for remaining > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := io.ReadFull(reader, buf[:min(int64(len(buf)), remaining)])
		if err != nil {
			return err
		}
		if written, err := dst.Write(buf[:n]); err != nil {
			return err
		} else if written != n {
			return io.ErrShortWrite
		}
		remaining -= int64(n)
	}
	return nil
}

func (p *PinnedPart) Close() error { return p.file.Close() }
