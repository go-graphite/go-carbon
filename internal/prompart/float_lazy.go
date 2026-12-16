package prompart

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/go-graphite/go-carbon/internal/v2part"
)

type lazyFloatPart struct {
	dir, index string
	digest     v2part.Digest
	indexed    bool

	gate   chan struct{}
	opened *sealedPart
}

func deferFloatPart(root *os.Root, dir, indexes string, digest v2part.Digest, source v2part.Provenance, indexed, optionalIndex bool) (sealedPart, error) {
	f, err := root.Open(descriptorName)
	if err != nil {
		return sealedPart{}, err
	}
	d, err := readPartDescriptor(f, digest)
	if err = errors.Join(err, f.Close()); err != nil {
		return sealedPart{}, err
	}
	if d.Source != source || d.Series == 0 || d.Series != d.SourceRows {
		return sealedPart{}, errors.New("float part descriptor differs from seal")
	}
	for _, ref := range d.Files {
		info, err := root.Stat(ref.Name)
		if err != nil {
			return sealedPart{}, err
		}
		if !info.Mode().IsRegular() || uint64(info.Size()) != ref.Bytes {
			return sealedPart{}, errors.New("float part length differs from descriptor")
		}
	}
	index := filepath.Join(indexes, floatIndexCheckpointName(digest))
	if !optionalIndex {
		info, err := os.Stat(index)
		if err != nil {
			return sealedPart{}, err
		}
		if !info.Mode().IsRegular() || info.Size() == 0 {
			return sealedPart{}, errFloatIndexCheckpoint
		}
	}
	return sealedPart{desc: d, floatLazy: &lazyFloatPart{
		dir: dir, index: index, digest: digest, indexed: indexed, gate: make(chan struct{}, 1),
	}}, nil
}

func (l *lazyFloatPart) open(ctx context.Context, d partDescriptor) (*sealedPart, error) {
	select {
	case l.gate <- struct{}{}:
		defer func() { <-l.gate }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if l.opened != nil {
		return l.opened, ctx.Err()
	}
	root, err := os.OpenRoot(l.dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	runs, index, err := readFloatIndexCheckpoint(l.index, d, l.digest)
	if err != nil {
		// The derivative may be interrupted, deleted or damaged. The
		// canonical read verifies the part and rebuilds the exact index.
		part, err := openFloatPart(ctx, root, l.digest, d.Source, l.indexed, nil)
		if err != nil {
			return nil, err
		}
		part.mapFloatIndex()
		l.opened = &part
		return l.opened, nil
	}
	f, err := root.Open(d.Files[0].Name)
	if err != nil {
		return nil, err
	}
	part := sealedPart{desc: d, runs: runs, index: index, data: f}
	if err := part.verifyDataFrames(ctx); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	part.mapFloatIndex()
	l.opened = &part
	return l.opened, nil
}
