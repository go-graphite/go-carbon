package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon/moveadmin"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2placement"
	"github.com/go-graphite/go-carbon/internal/v2root"
)

type moveRetirementFlags struct {
	phase, sourceRoot, source, rollbackMap, handback string
}

func (r *moveRetirementFlags) bind(f *flag.FlagSet) {
	f.StringVar(&r.phase, "phase", "", "explicit retirement phase: prepare, commit, purge or rollback")
	f.StringVar(&r.sourceRoot, "source-root", "", "fenced offline donor store root")
	f.StringVar(&r.source, "source", "", "donor store incarnation in the fence receipts")
	f.StringVar(&r.rollbackMap, "rollback-map", "", "forward placement restoring the donor's write ownership")
	f.StringVar(&r.handback, "handback", "", "activation receipts for that placement")
}

var retirementID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

func (r moveRetirementFlags) run(ctx context.Context, out io.Writer, a *moveadmin.MoveAdmin, plan moveadmin.AdoptionPlan, check moveadmin.MoveCheck) error {
	if r.sourceRoot == "" || r.source == "" || !retirementID.MatchString(plan.ID) ||
		!slices.Contains([]string{"prepare", "commit", "purge", "rollback"}, r.phase) {
		return errors.New("move retire requires --source-root, --source and --phase prepare|commit|purge|rollback")
	}
	rollback := r.phase == "rollback"
	if rollback && (r.rollbackMap == "" || r.handback == "") ||
		!rollback && (r.rollbackMap != "" || r.handback != "") {
		return errors.New("move retire --phase rollback requires --rollback-map and --handback")
	}
	stage, err := os.OpenRoot(filepath.Join(a.Path(), "moves", "staged-"+plan.ID))
	if err != nil {
		return err
	}
	defer stage.Close()
	inventory, err := retirementInventory(stage, plan)
	if err != nil {
		return err
	}
	inventory.Source = r.source
	inventory.SourceRoot = r.sourceRoot
	if r.phase == "rollback" {
		next, err := readPlacementFile(r.rollbackMap, v2placement.Decode)
		if err != nil {
			return err
		}
		inventory.Rollback = &next
		inventory.Handback, err = readPlacementFile(r.handback, readMoveActivations)
		if err != nil {
			return err
		}
	}
	progress, err := a.Retire(ctx, r.phase, inventory, check)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(progress)
}

func retirementInventory(stage *os.Root, plan moveadmin.AdoptionPlan) (moveadmin.RetirementPlan, error) {
	out := moveadmin.RetirementPlan{AdoptionPlan: plan}
	raw, err := readCopyReceipt(stage, "snapshot.json")
	if err != nil {
		return out, err
	}
	copy, err := parsePartManifest(raw)
	if err != nil {
		return out, err
	}
	out.SnapshotSHA = partDigest(raw)
	for _, f := range copy.Files {
		name := f.Name
		if copy.Format == inventoryGCP3 {
			if name == "restart.lock" {
				continue
			}
			var inCatalog bool
			name, inCatalog = strings.CutPrefix(name, v2root.NativeCatalogDir+"/")
			if !inCatalog {
				return out, fmt.Errorf("retirement requires one native catalog, found %q", f.Name)
			}
		}
		out.Files = append(out.Files, moveadmin.MoveFile{Name: name, Bytes: f.Bytes, SHA256: f.SHA256})
	}
	if copy.Format == inventoryPrometheus {
		raw, err := readCopyReceipt(stage, "store/block.json")
		if err != nil {
			return out, err
		}
		pin := slices.IndexFunc(copy.Files, func(f partFile) bool { return f.Name == "block.json" })
		if pin < 0 || partDigest(raw) != copy.Files[pin].SHA256 {
			return out, errors.New("retirement block manifest changed")
		}
		var imported struct {
			Block string `json:"block"`
		}
		if err := json.Unmarshal(raw, &imported); err != nil || imported.Block == "" {
			return out, errors.Join(errors.New("retirement has no verified block ID"), err)
		}
		out.Block = imported.Block
	}
	return out, nil
}

func moveProgress(args []string, out io.Writer) error {
	f := flag.NewFlagSet("move progress", flag.ContinueOnError)
	root := f.String("source-root", "", "offline donor store root")
	id := f.String("id", "", "retirement operation ID")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *root == "" || *id == "" {
		return errors.New("move progress requires --source-root and --id")
	}
	progress, err := moveadmin.ReadRetirementProgress(*root, *id)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(progress)
}

func movePlacement(args []string, out io.Writer) error {
	f := flag.NewFlagSet("move placement", flag.ContinueOnError)
	root := f.String("root", "", "destination owner root with a committed placement")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *root == "" {
		return errors.New("move placement requires --root")
	}
	placement, err := moveadmin.ReadMovePlacement(*root)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(placement)
	if err != nil {
		return err
	}
	_, err = out.Write(raw)
	return err
}
