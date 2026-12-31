package prompart

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

type catalogMount struct {
	key, owner  string
	first, last uint64
	generation  catalogGeneration
	pin         v2part.Digest
	blocks      []sealedBlock
	reused      bool
}

type s3CatalogDiscovery struct {
	prefix         string
	current        queryCatalog // Last verified coverage, including during legacy fallback.
	pin            string       // Set only while that catalog is mounted.
	mounted        map[string]catalogMount
	static         map[string]struct{}
	readerID       string
	managed        bool
	compactManaged bool
}

func (d *s3PublicationDiscovery) refreshCatalog(ctx context.Context, r *Reader, workers int) (err error) {
	c := d.catalog
	state, err := d.source.readCatalogState(ctx, c.prefix)
	// Once seen, retirement metadata cannot disappear and permit fallback.
	c.compactManaged = c.compactManaged || state.state.Compact != nil
	c.managed = c.managed || c.compactManaged || state.state.Floor.Root != ""
	defer func() {
		if err != nil && (c.managed || errors.Is(err, ErrS3CatalogCoverage)) {
			err = errors.Join(ErrS3CatalogCoverage, err)
			r.setCatalogCoverageError(err)
		}
	}()
	if err != nil {
		return errors.Join(ErrS3CatalogCoverage, err)
	}
	if c.managed && state.etag == "" || c.compactManaged && state.state.Compact == nil {
		return ErrS3CatalogCoverage
	}

	var required queryCatalog
	pointer, etag, _, err := readCatalogPointer(ctx, d.source, c.prefix)
	if err == nil {
		required = c.current
		if pointer.Root != c.pin || !slices.Equal(pointer.Floors, required.floors()) {
			required, err = d.source.readCatalog(ctx, c.prefix, pointer)
		}
		if err == nil && (d.prefix != "" && d.prefix != required.Seals || !required.follows(c.current)) {
			err = fmt.Errorf("%w: catalog coverage regressed or seal prefix changed", ErrS3Corrupt)
		}
		if err == nil {
			err = d.source.verifyCatalogFloor(ctx, c.prefix, state.state, required)
		}
		if err == nil && required.CompactOnly && !c.compactManaged &&
			slices.ContainsFunc(required.Owners, func(o catalogOwner) bool { return o.RetainedBeforeMS != 0 }) {
			err = ErrS3CatalogCoverage
		}
		if err == nil && required.CompactOnly && d.prefix == "" && !c.compactManaged {
			// Catalog-only primary readers do not list the loose namespace.
			// Check its enrollment marker before accepting a missing registry.
			marker, markerErr := d.source.compactCoverageMarker(ctx, required.Seals)
			if markerErr != nil || marker == c.prefix {
				err = errors.Join(ErrS3CatalogCoverage, markerErr)
			}
		}
		if err == nil && c.compactManaged {
			err = d.source.verifyManagedCompactRoot(ctx, c.prefix, state.state, required, d.prefix != "")
			if len(c.static) != 0 {
				err = ErrS3CatalogCoverage
			}
		}
		if err == nil {
			mounts, retired, openErr := d.catalogMounts(ctx, required)
			if openErr == nil && retired {
				if state.state.Floor.Root == "" {
					openErr = ErrS3CatalogCoverage
				} else if err := d.source.readCatalogRetiredMarker(ctx, c.prefix, required.Seals); err != nil {
					openErr = errors.Join(ErrS3CatalogCoverage, err)
				}
			}
			if openErr == nil {
				current := &committedCatalog{pointer: pointer, root: required, etag: etag}
				openErr = d.installCatalogMounts(ctx, r, mounts, workers, current, state)
			}
			if openErr == nil {
				c.current, c.pin = required, pointer.Root
				return nil
			}
			err = openErr
		}
	}
	if c.managed || errors.Is(err, ErrS3CatalogCoverage) {
		return err
	}
	if d.prefix == "" {
		return fmt.Errorf("open catalog-only Prometheus inventory: %w", err)
	}
	if !errors.Is(err, ErrS3Incomplete) || c.pin != "" || required.Seals != "" {
		slog.Warn("fall back to Prometheus S3 seal slots", "error", err)
	}
	// A reader that knows the covered extent must not replace its verified
	// view with a short legacy inventory once covered slots are removed.
	mounts, fallbackErr := d.legacyCatalogMounts(ctx, c.current, required)
	if fallbackErr == nil {
		fallbackErr = d.installCatalogMounts(ctx, r, mounts, workers, nil, state)
	}
	if fallbackErr != nil {
		return errors.Join(err, fallbackErr)
	}
	c.pin = ""
	return nil
}

func (d *s3PublicationDiscovery) legacyCatalogMounts(ctx context.Context, previous, proposed queryCatalog) ([]catalogMount, error) {
	for _, owner := range previous.Owners {
		for _, generation := range owner.Generations {
			if generation.Revision > 1 {
				return nil, fmt.Errorf("%w: legacy slots cannot verify a mounted catalog amendment", ErrS3Incomplete)
			}
		}
	}
	prefix := sealCommitRoot + d.prefix + "/"
	keys, err := d.source.listUploadSlots(ctx, prefix, true)
	if err != nil {
		return nil, err
	}
	slices.Sort(keys)
	var mounts []catalogMount
	tail := make(map[string]uint64)
	for _, key := range keys {
		owner, id, _ := strings.Cut(strings.TrimPrefix(key, prefix), "/")
		last, _ := strconv.ParseUint(id, 10, 64)
		if last <= tail[owner] {
			return nil, fmt.Errorf("%w: repeated seal slot %q", ErrS3Corrupt, key)
		}
		mounts = append(mounts, catalogMount{key: key, owner: owner, first: tail[owner] + 1, last: last})
		tail[owner] = last
	}
	for _, catalog := range []queryCatalog{previous, proposed} {
		if catalog.Seals != d.prefix {
			continue
		}
		for _, owner := range catalog.Owners {
			if tail[owner.Owner] < owner.LooseAfter {
				return nil, fmt.Errorf("%w: legacy seals end before the known catalog boundary", ErrS3Incomplete)
			}
		}
	}
	return mounts, nil
}

func (d *s3PublicationDiscovery) catalogMounts(ctx context.Context, catalog queryCatalog) ([]catalogMount, bool, error) {
	owners := make(map[string]uint64, len(catalog.Owners))
	var mounts []catalogMount
	for _, owner := range catalog.Owners {
		owners[owner.Owner] = owner.LooseAfter
		for _, g := range owner.Generations {
			key := catalogShard(d.catalog.prefix, owner.Owner, g)
			mounts = append(mounts, catalogMount{key: key, owner: owner.Owner, first: g.First, last: g.Last, generation: g})
		}
	}
	if d.prefix == "" {
		return mounts, false, nil
	}
	prefix := sealCommitRoot + d.prefix + "/"
	discovered, retired, err := d.source.listSealOwners(ctx, prefix)
	if err != nil {
		return nil, retired, err
	}
	for _, owner := range discovered {
		through := owners[owner]
		ownerPrefix := prefix + owner + "/"
		keys, err := d.source.listSealTail(ctx, ownerPrefix, through, 0)
		if err != nil {
			return nil, retired, err
		}
		for _, key := range keys {
			last, _ := strconv.ParseUint(strings.TrimPrefix(key, ownerPrefix), 10, 64)
			mounts = append(mounts, catalogMount{key: key, owner: owner, first: through + 1, last: last})
			through = last
		}
	}
	return mounts, retired, nil
}

func (d *s3PublicationDiscovery) installCatalogMounts(ctx context.Context, r *Reader, mounts []catalogMount, workers int,
	managed *committedCatalog, state catalogStateReceipt,
) (err error) {
	c := d.catalog
	through := make(map[string]uint64)
	if managed != nil {
		for _, floor := range managed.pointer.Floors {
			through[floor.Owner] = floor.LooseAfter
		}
	}
	for _, mount := range mounts {
		through[mount.owner] = max(through[mount.owner], mount.last)
	}
	if c.compactManaged && d.prefix != "" {
		proof := state.state.Compact
		owner := fmt.Sprintf("%x", proof.Owner)
		if len(through) != 1 || through[owner] < proof.SealedThrough {
			return fmt.Errorf("%w: hybrid reader lost the enrolled seal tail", ErrS3CatalogCoverage)
		}
	}
	for _, previous := range c.mounted {
		if through[previous.owner] < previous.last {
			return fmt.Errorf("%w: publication inventory lost coverage for owner %q", ErrS3Incomplete, previous.owner)
		}
	}
	// All writes to the managed inventory go through this refresh loop.
	next := make(map[string]catalogMount, len(mounts))
	var fresh []sealedBlock
	defer func() {
		if err != nil {
			err = errors.Join(err, closeCatalogBlocks(fresh))
		}
	}()
	err = openParts(ctx, len(mounts), workers, func(ctx context.Context, i int) error {
		mount := &mounts[i]
		old, found := c.mounted[mount.key]
		if found && old.first == mount.first && old.last == mount.last &&
			old.generation.Seal == mount.generation.Seal && slices.Equal(old.generation.Tenants, mount.generation.Tenants) {
			mount.blocks, mount.pin, mount.reused = old.blocks, old.pin, true
			return nil
		}
		if mount.generation.Manifest != "" {
			mount.pin, _ = catalogDigest(mount.generation.Manifest)
			blocks, err := d.source.openCatalogGeneration(ctx, c.prefix, mount.owner, mount.generation)
			order := sealCommitRoot + d.prefix + "/" + mount.owner + "/" + sealSequence(mount.generation.Precedence)
			for i := range blocks {
				blocks[i].publicationKey = order
			}
			mount.blocks = blocks
			return err
		}
		pin, err := d.source.readUploadSlot(ctx, mount.key)
		if err != nil {
			return err
		}
		mount.pin = pin
		mount.blocks, err = d.source.openSealPublication(ctx, mount.key, pin, mount.owner, mount.first, mount.last)
		return err
	})
	changed := len(mounts) != len(c.mounted)
	var seals []sealedBlock
	for _, mount := range mounts {
		if !mount.reused {
			fresh = append(fresh, mount.blocks...)
			changed = true
		}
		next[mount.key] = mount
		seals = append(seals, mount.blocks...)
	}
	if err != nil {
		return err
	}
	var uploads []sealedBlock
	var loaded []string
	if d.prefix != "" {
		uploads, loaded, err = d.openCatalogUploads(ctx)
		fresh = append(fresh, uploads...)
		if err != nil {
			return err
		}
	}
	lease, err := d.pinCatalogSnapshot(ctx, managed, mounts, state)
	if err != nil {
		return err
	}
	if !changed && len(loaded) == 0 {
		r.mu.Lock()
		r.catalogLease, r.catalogCoverageErr = lease, nil
		r.mu.Unlock()
		return nil
	}
	r.lockInventory()
	// Keep static pins and imported inventories. Replace all query publications
	// for seals together, keeping the previous snapshot pinned until the swap.
	static := make([]sealedBlock, 0, len(r.blocks))
	dynamic := uploads
	known := make(map[[2]string]struct{})
	for _, block := range r.blocks {
		switch {
		case block.publicationKey == "":
			static = append(static, block)
		case !block.uploaded:
			continue
		default:
			dynamic = append(dynamic, block)
		}
		if block.manifest.Block != "" {
			known[[2]string{block.manifest.Tenant, block.manifest.Block}] = struct{}{}
		}
	}
	for _, block := range uploads {
		id := [2]string{block.manifest.Tenant, block.manifest.Block}
		if _, exists := known[id]; exists {
			r.unlockInventory()
			return fmt.Errorf("%w: duplicate block %q for tenant %q", ErrS3Corrupt, id[1], id[0])
		}
		known[id] = struct{}{}
	}
	dynamic = append(dynamic, seals...)
	slices.SortStableFunc(dynamic, func(a, b sealedBlock) int {
		return strings.Compare(a.publicationKey, b.publicationKey)
	})
	static = append(static, dynamic...)
	r.blocks = static
	r.catalogLease, r.catalogCoverageErr = lease, nil
	r.versions = cacheVersions{enabled: r.versions.enabled}
	r.unlockInventory()

	fresh = nil // The reader now owns the new blocks.
	for _, key := range loaded {
		d.loaded[key] = struct{}{}
	}
	for key, old := range c.mounted {
		if !next[key].reused {
			if err := closeCatalogBlocks(old.blocks); err != nil {
				slog.Warn("close replaced Prometheus S3 inventory", "error", err)
			}
		}
	}
	c.mounted = next
	return nil
}

func (d *s3PublicationDiscovery) openCatalogUploads(ctx context.Context) ([]sealedBlock, []string, error) {
	prefix := blockCommitRoot + d.prefix + "/"
	keys, err := d.source.listUploadSlots(ctx, prefix, false)
	if err != nil {
		return nil, nil, err
	}
	slices.Sort(keys)
	var blocks []sealedBlock
	var loaded []string
	for i, key := range keys {
		if i > 0 && keys[i-1] == key {
			return blocks, loaded, fmt.Errorf("%w: repeated block slot %q", ErrS3Corrupt, key)
		}
		if _, found := d.loaded[key]; found {
			continue
		}
		owner, id, _ := strings.Cut(strings.TrimPrefix(key, prefix), "/")
		pin, err := d.source.readUploadSlot(ctx, key)
		if err != nil {
			return blocks, loaded, err
		}
		block, err := d.source.openUploadPublication(ctx, key, pin, owner, id)
		if err != nil {
			return blocks, loaded, err
		}
		blocks = append(blocks, block)
		loaded = append(loaded, key)
	}
	return blocks, loaded, nil
}

func (s *s3ReadSource) listSealOwners(ctx context.Context, prefix string) ([]string, bool, error) {
	retired := false
	seen := make(map[string]struct{})
	err := s.listCatalogPages(ctx, &s3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket), Prefix: aws.String(prefix), Delimiter: aws.String("/"),
	}, false, func(page *s3.ListObjectsV2Output) error {
		for _, object := range page.Contents {
			if aws.ToString(object.Key) != prefix+catalogRetiredMarker {
				return fmt.Errorf("%w: unexpected object above seal-owner prefixes", ErrS3Corrupt)
			}
			retired = true
		}
		for _, common := range page.CommonPrefixes {
			owner, found := strings.CutPrefix(aws.ToString(common.Prefix), prefix)
			owner, directory := strings.CutSuffix(owner, "/")
			if !found || !directory || !validPublicationKey(owner, sealSequence(1), true) {
				return fmt.Errorf("%w: invalid seal owner prefix %q", ErrS3Corrupt, owner)
			}
			seen[owner] = struct{}{}
		}
		return nil
	})
	return slices.Sorted(maps.Keys(seen)), retired, err
}

func (s *s3ReadSource) listSealTail(ctx context.Context, prefix string, through uint64, batch int32) ([]string, error) {
	var keys []string
	start := prefix + sealSequence(through)
	input := &s3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket), Prefix: aws.String(prefix), StartAfter: aws.String(start),
	}
	if batch > 0 {
		input.MaxKeys = aws.Int32(batch)
	}
	err := s.listCatalogPages(ctx, input, batch > 0, func(page *s3.ListObjectsV2Output) error {
		for _, obj := range page.Contents {
			key := aws.ToString(obj.Key)
			id, found := strings.CutPrefix(key, prefix)
			n, err := strconv.ParseUint(id, 10, 64)
			if !found || err != nil || n <= through || sealSequence(n) != id {
				return fmt.Errorf("%w: invalid loose seal slot %q", ErrS3Corrupt, key)
			}
			keys = append(keys, key)
		}
		return nil
	})
	slices.Sort(keys)
	for i := 1; i < len(keys); i++ {
		if keys[i] == keys[i-1] {
			return nil, fmt.Errorf("%w: repeated loose seal slot %q", ErrS3Corrupt, keys[i])
		}
	}
	return keys, err
}

func (s *s3ReadSource) listCatalogPages(ctx context.Context, input *s3.ListObjectsV2Input, firstPage bool, visit func(*s3.ListObjectsV2Output) error) error {
	pages := s3.NewListObjectsV2Paginator(s.client, input, func(o *s3.ListObjectsV2PaginatorOptions) {
		o.StopOnDuplicateToken = true
	})
	for pages.HasMorePages() {
		call, cancel := context.WithTimeout(ctx, s.timeout)
		page, err := pages.NextPage(call)
		cancel()
		if err != nil {
			return err
		}
		if aws.ToBool(page.IsTruncated) && (!pages.HasMorePages() || aws.ToString(page.NextContinuationToken) == "") {
			return fmt.Errorf("%w: invalid seal pagination for %q", ErrS3Corrupt, aws.ToString(input.Prefix))
		}
		if err := visit(page); err != nil {
			return err
		}
		if firstPage {
			return nil
		}
	}
	return nil
}
