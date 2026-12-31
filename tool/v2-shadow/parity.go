package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2read"
	"github.com/go-graphite/go-carbon/tags"
	"github.com/go-graphite/go-whisper"
)

type parityDifference struct {
	Name    string `json:"name"`
	Kind    string `json:"kind"`
	Archive int    `json:"archive"`
	Time    int64  `json:"time,omitempty"`
	Classic string `json:"classic,omitempty"`
	Native  string `json:"native,omitempty"`
}

type parityResult struct {
	ClassicNames   int                `json:"classic_names"`
	NativeNames    int                `json:"native_names"`
	ComparedNames  int                `json:"compared_names"`
	Archives       int                `json:"archives"`
	Slots          uint64             `json:"slots"`
	Occupied       uint64             `json:"classic_occupied_slots"`
	MissingClassic int                `json:"missing_classic"`
	MissingNative  int                `json:"missing_native"`
	PolicyDiffs    int                `json:"policy_differences"`
	SlotDiffs      uint64             `json:"slot_differences"`
	Examples       []parityDifference `json:"examples,omitempty"`
}

func (r *parityResult) example(d parityDifference) {
	if len(r.Examples) < 20 {
		r.Examples = append(r.Examples, d)
	}
}

func runParity(ctx context.Context, native, classic string, now int64, out io.Writer) (err error) {
	if now <= 0 || now > math.MaxUint32 {
		return errors.New("classic parity requires a positive Unix timestamp in -now")
	}
	store, reader, err := v2daemon.OpenServing(ctx, native)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, reader.Close(), store.Close()) }()
	result, err := verifyParity(ctx, reader, classic, now)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(out).Encode(result); err != nil {
		return err
	}
	if result.ComparedNames == 0 || result.Slots == 0 || result.Occupied == 0 {
		return errors.New("classic parity found no populated common archive")
	}
	if result.MissingClassic != 0 || result.MissingNative != 0 || result.PolicyDiffs != 0 || result.SlotDiffs != 0 {
		return errors.New("classic and native shadow differ")
	}
	return nil
}

func verifyParity(ctx context.Context, reader *v2read.Reader, root string, now int64) (parityResult, error) {
	files := make(map[string]struct{})
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("classic parity requires a direct Whisper snapshot: %s is a symlink", path)
		}
		if !entry.Type().IsRegular() || !strings.HasSuffix(entry.Name(), ".wsp") {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		files[rel] = struct{}{}
		return nil
	})
	if err != nil {
		return parityResult{}, err
	}

	type policy struct {
		name string
		cfg  sealrollup.Config
	}
	var metrics []policy
	err = reader.VisitPolicies(ctx, func(name string, cfg sealrollup.Config) error {
		metrics = append(metrics, policy{name, cfg})
		return nil
	})
	if err != nil {
		return parityResult{}, err
	}

	result := parityResult{ClassicNames: len(files), NativeNames: len(metrics)}
	for _, metric := range metrics {
		name := metric.name
		candidates := []string{strings.ReplaceAll(name, ".", string(filepath.Separator)) + ".wsp"}
		if strings.ContainsRune(name, ';') {
			candidates = append(candidates, tags.FilePath("", name, false)+".wsp", tags.FilePath("", name, true)+".wsp")
		}
		found := false
		for _, path := range candidates {
			if _, ok := files[path]; !ok {
				continue
			}
			if found {
				return result, fmt.Errorf("multiple classic files for %q", name)
			}
			found = true
			delete(files, path)
			if err := compareMetric(ctx, reader, filepath.Join(root, path), name, metric.cfg, now, &result); err != nil {
				return result, err
			}
		}
		if !found {
			result.MissingClassic++
			result.example(parityDifference{Name: name, Kind: "missing_classic"})
		}
	}
	var extra []string
	for path := range files {
		extra = append(extra, path)
	}
	sort.Strings(extra)
	result.MissingNative = len(extra)
	for _, path := range extra {
		result.example(parityDifference{Name: path, Kind: "missing_native"})
	}
	return result, nil
}

func compareMetric(ctx context.Context, reader *v2read.Reader, path, name string, policy sealrollup.Config, now int64, result *parityResult) (err error) {
	w, err := whisper.OpenWithOptions(path, &whisper.Options{ExistingOnly: true, Now: func() time.Time { return time.Unix(now, 0) }})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, w.Close()) }()
	retentions := w.Retentions()
	policyDiff := func() error {
		result.PolicyDiffs++
		result.example(parityDifference{Name: name, Kind: "policy"})
		return nil
	}
	if len(retentions) != len(policy.Archives) || sealrollup.Method(w.AggregationMethod()) != policy.Method ||
		math.Float32bits(w.XFilesFactor()) != math.Float32bits(policy.XFilesFactor) {
		return policyDiff()
	}
	for i, r := range retentions {
		if int64(r.SecondsPerPoint()) != policy.Archives[i].Step || int64(r.NumberOfPoints()) != policy.Archives[i].Count {
			return policyDiff()
		}
	}
	result.ComparedNames++
	for index := range retentions {
		start, step, native, err := reader.RetentionArchive(ctx, name, index, now)
		if err != nil {
			return err
		}
		classic, err := w.ArchivePointsWithRollups(index)
		if err != nil {
			return err
		}
		result.Archives++
		result.Slots += uint64(len(native))
		for i, cell := range native {
			ts := start + int64(i)*step
			for len(classic) != 0 && int64(classic[0].Time) < ts {
				classic = classic[1:]
			}
			classicPresent := len(classic) != 0 && int64(classic[0].Time) == ts
			var bits uint64
			if classicPresent {
				bits = math.Float64bits(classic[0].Value)
				result.Occupied++
				classic = classic[1:]
			}
			if nativePresent := cell.Time != 0; nativePresent != classicPresent || nativePresent && bits != cell.Bits {
				result.SlotDiffs++
				result.example(parityDifference{Name: name, Kind: "slot", Archive: index, Time: ts,
					Classic: slotBits(classicPresent, bits), Native: slotBits(nativePresent, cell.Bits)})
			}
		}
	}
	return nil
}

func slotBits(present bool, bits uint64) string {
	if !present {
		return "absent"
	}
	return fmt.Sprintf("%016x", bits)
}
