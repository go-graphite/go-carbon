package movecatalog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2dict"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/v2root"
)

// MoveOwner pins an existing offline writer's committed catalog under the same
// exclusive lock used by intake, maintenance and snapshots. Opening it does
// not run writer recovery or publish a catalog generation.
type MoveOwner struct {
	engine *v2core.Engine
	path   string
	catalog
}

func OpenMoveOwner(ctx context.Context, path string) (_ *MoveOwner, err error) {
	if path == "" {
		return nil, errors.New("native root required")
	}
	path, err = filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	path, err = filepath.EvalSymlinks(path)
	if err != nil {
		return nil, err
	}
	e, err := v2core.OpenReadOnly(ctx, path)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, e.Close())
		}
	}()

	if info, err := os.Lstat(filepath.Join(path, "restart.lock")); err != nil || !info.Mode().IsRegular() {
		return nil, errors.Join(errors.New("move staging requires a committed owner lock"), err)
	}
	if info, err := os.Lstat(filepath.Join(path, v2root.NativeCatalogDir)); err != nil || !info.IsDir() {
		return nil, errors.Join(errors.New("move staging requires a bootstrapped owner"), err)
	}
	for _, name := range []string{"restart.json", "prometheus/imported"} {
		if _, err := os.Lstat(filepath.Join(path, name)); !errors.Is(err, os.ErrNotExist) {
			return nil, errors.Join(fmt.Errorf("move staging requires an offline writer without %s", name), err)
		}
	}

	c, err := readCatalog(ctx, e)
	if err != nil {
		return nil, err
	}
	return &MoveOwner{e, path, c}, nil
}

func (m *MoveOwner) Close() error { return m.engine.Close() }
func (m *MoveOwner) Path() string { return m.path }

// Identity names the physical catalog whose IDs the move will reference.
func (m *MoveOwner) Identity() (v2part.Group, string) { return m.group, m.digest }

type catalog struct {
	group  v2part.Group
	digest string
	names  map[string]MoveSource
	parts  int
	sealed bool
}

func readCatalog(ctx context.Context, e *v2core.Engine) (_ catalog, err error) {
	s, err := e.Snapshot()
	if err != nil {
		return catalog{}, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	parts, err := s.Parts()
	if err != nil {
		return catalog{}, err
	}
	l0, err := s.L0()
	if err != nil {
		return catalog{}, err
	}
	var policies []v2core.ApplicationPolicy
	if err := s.VisitPolicies(ctx, func(policy v2core.ApplicationPolicy) error {
		policies = append(policies, policy)
		return nil
	}); err != nil {
		return catalog{}, err
	}
	if len(policies) == 0 {
		return catalog{}, errors.New("move staging requires a nonempty packed dictionary")
	}
	group := policies[0].Group
	names := make(map[string]MoveSource, len(policies))
	bindings := make([]v2dict.PolicyBinding, 0, len(policies))
	for _, policy := range policies {
		if err := ctx.Err(); err != nil {
			return catalog{}, err
		}
		id, found, err := s.PackedID(group, policy.Name)
		if err != nil || !found {
			return catalog{}, errors.Join(fmt.Errorf("missing packed ID for %q", policy.Name), err)
		}
		definition, err := json.Marshal(policy.Config())
		if err != nil {
			return catalog{}, err
		}
		_, shard, local := v2core.UnpackID(id)
		digest := sha256.Sum256(definition)
		names[policy.Name] = MoveSource{id, hex.EncodeToString(digest[:])}
		bindings = append(bindings, v2dict.PolicyBinding{
			NameID: v2dict.NameID{VShard: shard, ID: local, Name: policy.Name}, Definition: definition,
		})
	}
	digest, err := v2dict.BindingDigest(string(group), bindings)
	return catalog{group, digest, names, len(parts), l0.Segments == 0}, err
}

// WriteGraphiteMove builds a new read generation without changing the existing
// offline owner or its lock. Both Graphite views remain pinned until it returns.
func (m *MoveOwner) WriteGraphiteMove(ctx context.Context, active, donor, dest, id string, names []MoveName) (err error) {
	current := m.engine
	if active != m.path {
		current, err = v2core.OpenReadOnly(ctx, active)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, current.Close()) }()
	}
	from, err := v2core.OpenReadOnly(ctx, donor)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, from.Close()) }()
	source, err := from.Snapshot()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, source.Close()) }()
	target, err := current.Snapshot()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, target.Close()) }()
	ids := make(map[string]uint64, len(names))
	for _, name := range names {
		ids[name.Name] = name.DestinationID
	}
	if err := v2core.WriteMoveUnion(ctx, target, source, ids, dest, id); err != nil {
		return err
	}
	built, err := v2core.OpenReadOnly(ctx, dest)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, built.Close()) }()
	snapshot, err := built.Snapshot()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, snapshot.Close()) }()
	// Prepare the Find projection before the generation is fingerprinted.
	_, err = snapshot.FindIndex(ctx)
	return err
}
