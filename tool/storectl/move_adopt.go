package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core/movecatalog"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon/moveadmin"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2placement"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"golang.org/x/sync/errgroup"
)

func moveAdopt(ctx context.Context, verb string, args []string, out io.Writer) (err error) {
	f := flag.NewFlagSet("move "+verb, flag.ContinueOnError)
	var p placementFlags
	p.bind(f)
	root := f.String("root", "", "existing offline native owner")
	id := f.String("id", "", "staged move ID")
	next := f.String("next-map", "", "successor placement map JSON")
	activations := f.String("activations", "", "placement activation receipts JSON array")
	intentSHA := f.String("expect-intent", "", "SHA-256 of the canonical G47 intent")
	epoch := f.Uint64("expect-epoch", 0, "require this write epoch on every copied key (optional)")
	promRoot := f.String("prom-root", "", "existing immutable Prometheus import root for the first Prometheus adoption")
	var retirement moveRetirementFlags
	if verb == "retire" {
		retirement.bind(f)
	}
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *root == "" || *id == "" || *next == "" || *activations == "" || *intentSHA == "" {
		return fmt.Errorf("move %s requires --root, --id, --next-map, --activations, --expect-intent and placement flags", verb)
	}
	before, err := p.open()
	if err != nil {
		return err
	}
	after, err := readPlacementFile(*next, v2placement.Decode)
	if err != nil {
		return err
	}
	evidence, err := readPlacementFile(*activations, readMoveActivations)
	if err != nil {
		return err
	}
	a, err := moveadmin.OpenMoveAdmin(ctx, *root)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, a.Close()) }()
	plan := moveadmin.AdoptionPlan{ID: *id, IntentSHA: *intentSHA, Replica: p.replica, Before: before, After: after, Activations: evidence}
	check := func(ctx context.Context, dir *os.Root, intent moveadmin.MoveIntent) (moveadmin.MovePayload, error) {
		return checkStagedMove(ctx, dir, intent, before, p, *epoch)
	}
	if verb == "retire" {
		return retirement.run(ctx, out, a, plan, check)
	}
	if verb == "verify" {
		r, err := a.Verify(ctx, plan, check)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(r)
	}
	r, installed, err := a.Adopt(ctx, plan, check, func(ctx context.Context, intent moveadmin.MoveIntent, staged, oldGraphite, oldPrometheus, dest string) (bool, bool, error) {
		source := filepath.Join(staged, "store")
		if intent.Format == inventoryGCP3 {
			if *promRoot != "" {
				return false, false, errors.New("--prom-root is only for the first Prometheus adoption")
			}
			err := a.WriteGraphiteMove(ctx, intent, oldGraphite, source, filepath.Join(dest, "graphite"))
			return true, false, err
		}
		if oldPrometheus != "" && *promRoot != "" {
			return false, false, errors.New("the active generation already pins a Prometheus inventory")
		}
		if oldPrometheus == "" && *promRoot != "" {
			oldPrometheus, err = filepath.EvalSymlinks(*promRoot)
			if err != nil {
				return false, false, err
			}
			oldPrometheus, err = filepath.Abs(oldPrometheus)
			if err != nil {
				return false, false, err
			}
			if pathContains(oldPrometheus, dest) || pathContains(dest, oldPrometheus) {
				return false, false, errors.New("existing Prometheus inventory and prepared generation must be disjoint")
			}
		}
		err := prompart.WriteMoveInventory(ctx, oldPrometheus, source, filepath.Join(dest, "prom"))
		return false, true, err
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(struct {
		Installed bool               `json:"installed"`
		Receipt   moveadmin.Adoption `json:"receipt"`
	}{installed, r})
}

func readMoveActivations(r io.Reader) ([]v2placement.Activation, error) {
	var out []v2placement.Activation
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	if err := d.Decode(&out); err != nil {
		return nil, err
	}
	if err := d.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing data in placement activation receipts")
	}
	return out, nil
}

func checkStagedMove(ctx context.Context, dir *os.Root, intent moveadmin.MoveIntent, doc v2placement.Document, p placementFlags, epoch uint64) (_ moveadmin.MovePayload, err error) {
	var payload moveadmin.MovePayload
	if intent.Request.MapSHA256 != p.digest {
		return payload, v2placement.ErrStaleEpoch
	}
	snapshotRaw, err := readCopyReceipt(dir, "snapshot.json")
	if err != nil {
		return payload, err
	}
	if partDigest(snapshotRaw) != intent.Request.SnapshotSHA256 {
		return payload, errors.New("staged snapshot receipt digest changed")
	}
	snapshot, err := parsePartManifest(snapshotRaw)
	if err != nil {
		return payload, err
	}
	raw, err := readCopyReceipt(dir, "placement.json")
	if err != nil {
		return payload, err
	}
	expected, err := mapPartKeys(doc, p.replica, p.namespace, intent.Request.Destination, snapshot)
	if err != nil {
		return payload, err
	}
	canonical, err := json.Marshal(expected)
	if err != nil {
		return payload, err
	}
	if partDigest(raw) != intent.Request.PlacementSHA256 || !bytes.Equal(canonical, raw) {
		return payload, errors.New("staged placement receipt differs from the verified placement")
	}
	keys := make([]movecatalog.MoveKey, 0, len(expected.Keys))
	for _, key := range expected.Keys {
		if epoch != 0 && key.Epoch != epoch {
			return payload, fmt.Errorf("%q at epoch %d, expected %d: %w", key.Name, key.Epoch, epoch, v2placement.ErrStaleEpoch)
		}
		keys = append(keys, movecatalog.MoveKey(key))
	}
	store, err := openStagingStore(dir, "store")
	if err != nil {
		return payload, err
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	if err := verifyMoveFileSet(store, snapshot.Files); err != nil {
		return payload, err
	}
	group, copyCtx := errgroup.WithContext(ctx)
	group.SetLimit(4)
	for _, entry := range snapshot.Files {
		group.Go(func() error {
			ok, err := existingPart(copyCtx, store, entry)
			if err == nil && !ok {
				return fmt.Errorf("missing verified staged file %q", entry.Name)
			}
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return payload, err
	}
	var names map[string]movecatalog.MoveSource
	if snapshot.Format == inventoryGCP3 {
		var parts int
		names, parts, err = movecatalog.ReadMoveDictionary(ctx, store.Name())
		if err != nil || parts != snapshot.Parts {
			return payload, errors.Join(err, errors.New("staged Graphite catalog differs from the snapshot"))
		}
	} else {
		// G47 verified and pinned the complete part bytes and scanned every
		// imported index. An unchanged byte digest proves that inventory.
		names = make(map[string]movecatalog.MoveSource, len(keys))
		for _, k := range keys {
			names[k.Name] = movecatalog.MoveSource{}
		}
	}
	return moveadmin.MovePayload{Format: snapshot.Format, Parts: snapshot.Parts, Files: len(snapshot.Files), Keys: keys, Source: names}, nil
}
