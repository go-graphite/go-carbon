//go:build linux || darwin

package prompart

import (
	"context"
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func (r *labelResidency) load(ctx context.Context, m *mappedIndex, file *os.File, identity indexFileIdentity, sections [imageSections][]byte) error {
	ends := len(m.symbolEnds)
	size := ends + len(m.symbols)
	if size == 0 {
		return nil
	}
	page := os.Getpagesize()
	charge := int64((size-1)/page+1) * int64(page)
	if !r.reserve(charge) {
		return nil
	}

	data, err := readImmutableLabelSections(ctx, file, identity, sections)
	if err != nil {
		r.used.Add(-charge)
		if errors.Is(err, unix.ENOMEM) {
			return nil
		}
		return err
	}
	m.symbolEnds, m.symbols = data[:ends:ends], data[ends:]
	if cacheMappedLabelRows {
		if slots, bytes := r.reserveMappedLabelRows(m.rowCount()); slots > 0 {
			m.rowLabels = make([]mappedLabelSlot, slots)
			charge += bytes
		}
	}
	m.releaseLabels = func() error {
		err := unix.Munmap(data)
		r.used.Add(-charge)
		return err
	}
	return nil
}

func readImmutableLabelSections(ctx context.Context, file *os.File, identity indexFileIdentity, sections [imageSections][]byte) (_ []byte, err error) {
	before, err := identifyIndexFile(file)
	if err != nil {
		return nil, err
	}
	if before != identity {
		return nil, errIndexImage
	}
	ends := len(sections[imageSymbolEnds])
	size := ends + len(sections[imageSymbols])
	data, err := unix.Mmap(-1, 0, size, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, unix.Munmap(data))
		}
	}()
	for i, section := range [...]int{imageSymbolEnds, imageSymbols} {
		offset := imageSectionOffset(sections, section)
		dst := data[i*ends : i*ends+len(sections[section])]
		if offset > identity.Size || int64(len(dst)) > identity.Size-offset {
			return nil, errIndexImage
		}
		for start := 0; start < len(dst); {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			end := start + min(1<<20, len(dst)-start)
			if _, err := file.ReadAt(dst[start:end], offset+int64(start)); err != nil {
				return nil, err
			}
			start = end
		}
	}
	after, err := identifyIndexFile(file)
	if err != nil {
		return nil, err
	}
	if after != before {
		return nil, errIndexImage
	}
	if err := unix.Mprotect(data, unix.PROT_READ); err != nil {
		return nil, err
	}
	return data, nil
}
