package prompart

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

type lazyFloatPart struct {
	dir, index string
	digest     v2part.Digest
	indexed    bool
	remote     *remoteFloatPart

	gate   chan struct{}
	opened *sealedPart
}

func deferFloatPart(root *os.Root, dir, indexes string, digest v2part.Digest, source v2part.Provenance, indexed, optionalIndex bool) (sealedPart, error) {
	d, err := readFloatPartDescriptor(root, digest, source)
	if err != nil {
		return sealedPart{}, err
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

func readFloatPartDescriptor(root *os.Root, digest v2part.Digest, source v2part.Provenance) (partDescriptor, error) {
	f, err := root.Open(descriptorName)
	if err != nil {
		return partDescriptor{}, err
	}
	d, err := readPartDescriptor(f, digest)
	if err = errors.Join(err, f.Close()); err != nil {
		return partDescriptor{}, err
	}
	if d.Source != source || d.Series == 0 || d.Series != d.SourceRows {
		return partDescriptor{}, errors.New("float part descriptor differs from seal")
	}
	return d, nil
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
	if l.remote != nil {
		part, err := l.remote.open(ctx, d)
		if err != nil {
			return nil, err
		}
		l.opened = &part
		return l.opened, nil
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

// WarmRecentFloatSeals prepares the last two hours of active local seals
// relative to each tenant's recovered watermark. Run dispatches part indexes
// in order and returns after all dispatched work finishes.
func (r *Reader) WarmRecentFloatSeals(ctx context.Context, run func(int, func(int))) (int, error) {
	const window = int64(2 * time.Hour / time.Millisecond)

	r.mu.RLock()
	defer r.mu.RUnlock()
	type warmPart struct {
		part *sealedPart
		end  int64
	}
	var recent []warmPart
	blocks := r.snapshotBlocks()
	for i := r.floatSealed - 1; i >= r.floatArchived; i-- {
		b := &blocks[i]
		end := b.manifest.SourceBounds.MaxTime
		watermark := r.floatSealEnds[b.manifest.Tenant]
		if end <= max(watermark, math.MinInt64+window)-window {
			continue
		}
		for j := range b.parts {
			if part := &b.parts[j]; part.floatLazy != nil {
				recent = append(recent, warmPart{part, end})
			}
		}
	}
	// Late data can make generation order differ from timestamp order.
	slices.SortStableFunc(recent, func(a, b warmPart) int {
		return cmp.Compare(b.end, a.end)
	})

	var firstErr error
	var once sync.Once
	run(len(recent), func(i int) {
		if ctx.Err() != nil {
			return
		}
		part := recent[i].part
		if _, err := part.floatLazy.open(ctx, part.desc); err != nil {
			once.Do(func() { firstErr = fmt.Errorf("open %s: %w", part.floatLazy.dir, err) })
		}
	})
	return len(recent), errors.Join(firstErr, ctx.Err())
}

// openedView borrows an already opened part while the reader pins its inventory.
func (l *lazyFloatPart) openedView() *sealedPart {
	select {
	case l.gate <- struct{}{}:
		view := l.opened
		<-l.gate
		return view
	default:
		return nil
	}
}
