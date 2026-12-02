package storeinspect

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"unicode/utf8"
)

const replicasCaveat = "Name-hash population estimates; persisted non-pinned scans can disagree with live membership. Counts are not proof of missing writes. Compare encoded bytes only for paired names; encoded KV bytes are not compressed SST allocation."
const pairedCaveat = "Only directly paired exported names; no population estimate. Encoded key/value bytes are not compressed SST allocation. Oldest-point comparisons require identical retentions and nonempty archives; live reads are sequential."

type comparisonRow struct {
	Type       string          `json:"type"`
	Name       *string         `json:"name"`
	Kind       *int            `json:"kind"`
	Policy     any             `json:"policy"`
	Mod        *int64          `json:"sample_mod"`
	Live       *int64          `json:"sample_live"`
	Missing    *int64          `json:"missing_files"`
	Bytes      *int64          `json:"encoded_bytes"`
	Retentions json.RawMessage `json:"retentions"`
	Oldest     *[]int64        `json:"oldest"`
	Error      any             `json:"error"`
}
type comparisonSource struct {
	scan         *bufio.Scanner
	previous     string
	havePrevious bool
	summary      comparisonRow
	errors       int64
}

func (s *comparisonSource) next(ctx context.Context, bytesMode bool) (*comparisonRow, error) {
	for s.scan.Scan() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		line := s.scan.Text()
		if !utf8.ValidString(line) {
			return nil, errors.New("invalid UTF-8 JSONL")
		}
		if utf8.RuneCountInString(line) > 65536 {
			return nil, errors.New("JSONL record exceeds 64 KiB")
		}
		if strings.TrimSpace(line) == "" {
			continue
		}
		var row comparisonRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return nil, err
		}
		if !bytesMode && row.Type == "summary" {
			s.summary = row
			continue
		}
		want, sortedError := "name", "samples must have sorted unique names"
		if bytesMode {
			want, sortedError = "bytes", "byte probes must have sorted unique names"
		}
		if row.Type != want {
			return nil, fmt.Errorf("expected inspect %s JSONL", map[bool]string{true: "bytes", false: "names"}[bytesMode])
		}
		if row.Name == nil {
			return nil, errors.New("missing name")
		}
		if s.havePrevious && *row.Name <= s.previous {
			return nil, errors.New(sortedError)
		}
		s.previous, s.havePrevious = *row.Name, true
		if bytesMode {
			if pythonTruthy(row.Error) {
				s.errors++
				continue
			}
		} else {
			if row.Kind == nil {
				return nil, errors.New("missing kind")
			}
			if *row.Kind != 1 {
				continue
			}
		}
		return &row, nil
	}
	if err := s.scan.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			return nil, errors.New("JSONL record exceeds 64 KiB")
		}
		return nil, err
	}
	return nil, nil
}

func pythonTruthy(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case string:
		return x != ""
	case float64:
		return x != 0
	case []any:
		return len(x) != 0
	case map[string]any:
		return len(x) != 0
	default:
		return true
	}
}

type pair struct {
	Names            int64 `json:"names"`
	LeftBytes        int64 `json:"left_bytes"`
	RightBytes       int64 `json:"right_bytes"`
	LeftOlder        int64 `json:"left_older_archives"`
	RightOlder       int64 `json:"right_older_archives"`
	PolicyMismatches int64 `json:"policy_mismatches"`
}
type replicasReport struct {
	Type              string           `json:"type"`
	Inputs            []string         `json:"inputs"`
	Mod               int64            `json:"sample_mod"`
	Membership        map[string]int64 `json:"membership_samples"`
	Estimated         map[string]int64 `json:"estimated_membership_names"`
	Names             []int64          `json:"estimated_names"`
	PolicyDifferences int64            `json:"common_policy_differences"`
	Missing           []int64          `json:"missing_files"`
	Caveat            string           `json:"caveat"`
}
type pairedReport struct {
	Type   string           `json:"type"`
	Pairs  map[string]*pair `json:"pairs"`
	Errors [3]int64         `json:"errors"`
	Caveat string           `json:"caveat"`
}

func compareMain(ctx context.Context, mode string, args []string, out io.Writer) error {
	f := flag.NewFlagSet("storectl inspect "+mode, flag.ContinueOnError)
	format := f.String("format", "json", "json or table")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 3 {
		return errors.New("comparison requires exactly three sorted JSONL files")
	}
	if err := checkFormat(*format); err != nil {
		return err
	}
	bytesMode := mode == "compare-bytes"
	sources := [3]comparisonSource{}
	current := [3]*comparisonRow{}
	for i, path := range f.Args() {
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		defer file.Close()
		scan := bufio.NewScanner(file)
		scan.Buffer(make([]byte, 4096), 4*65537+1)
		// Retain newline: Python's 64 KiB limit includes the line terminator.
		scan.Split(func(data []byte, atEOF bool) (int, []byte, error) {
			for j, b := range data {
				if b == '\n' {
					if j > 0 && data[j-1] == '\r' {
						return j + 1, data[:j], nil
					}
					return j + 1, data[:j+1], nil
				}
			}
			if atEOF && len(data) > 0 {
				return len(data), data, nil
			}
			return 0, nil, nil
		})
		sources[i] = comparisonSource{scan: scan}
		current[i], err = sources[i].next(ctx, bytesMode)
		if err != nil {
			return err
		}
	}
	names := replicasReport{Type: "replicas", Inputs: f.Args(), Membership: map[string]int64{}, Estimated: map[string]int64{}, Names: []int64{}, Missing: []int64{}, Caveat: replicasCaveat}
	paired := pairedReport{Type: "paired_bytes", Pairs: map[string]*pair{"12": {}, "13": {}, "23": {}}, Caveat: pairedCaveat}
	for {
		var name string
		found := false
		for _, row := range current {
			if row != nil && (!found || *row.Name < name) {
				name, found = *row.Name, true
			}
		}
		if !found {
			break
		}
		var present []int
		key := ""
		for i, row := range current {
			if row != nil && *row.Name == name {
				present = append(present, i)
				key += fmt.Sprint(i + 1)
			}
		}
		if bytesMode {
			for a, left := range present {
				for _, right := range present[a+1:] {
					if err := comparePair(paired.Pairs[fmt.Sprintf("%d%d", left+1, right+1)], current[left], current[right]); err != nil {
						return err
					}
				}
			}
		} else {
			names.Membership[key]++
			if len(present) == 3 && (!reflect.DeepEqual(current[0].Policy, current[1].Policy) || !reflect.DeepEqual(current[0].Policy, current[2].Policy)) {
				names.PolicyDifferences++
			}
		}
		for _, i := range present {
			row, err := sources[i].next(ctx, bytesMode)
			if err != nil {
				return err
			}
			current[i] = row
		}
	}
	if bytesMode {
		for i := range sources {
			paired.Errors[i] = sources[i].errors
		}
		return writeResult(out, *format, paired)
	}
	for i := range sources {
		s := sources[i].summary
		if s.Mod == nil || *s.Mod == 0 || (i > 0 && *s.Mod != names.Mod) {
			return errors.New("missing summaries or different sample_mod values")
		}
		names.Mod = *s.Mod
		if s.Live == nil || s.Missing == nil {
			return errors.New("summary requires sample_live and missing_files")
		}
		names.Names = append(names.Names, *s.Live*names.Mod)
		names.Missing = append(names.Missing, *s.Missing)
	}
	for key, count := range names.Membership {
		names.Estimated[key] = count * names.Mod
	}
	return writeResult(out, *format, names)
}

func comparePair(p *pair, a, b *comparisonRow) error {
	if a.Bytes == nil || b.Bytes == nil || a.Retentions == nil || b.Retentions == nil {
		return errors.New("paired records require encoded_bytes and retentions")
	}
	p.Names++
	p.LeftBytes += *a.Bytes
	p.RightBytes += *b.Bytes
	var ar, br any
	if err := json.Unmarshal(a.Retentions, &ar); err != nil {
		return err
	}
	if err := json.Unmarshal(b.Retentions, &br); err != nil {
		return err
	}
	if !reflect.DeepEqual(ar, br) {
		p.PolicyMismatches++
		return nil
	}
	if a.Oldest == nil || b.Oldest == nil {
		return errors.New("paired records require oldest")
	}
	for i, oldA := range *a.Oldest {
		if i >= len(*b.Oldest) {
			break
		}
		oldB := (*b.Oldest)[i]
		if oldA != 0 && oldB != 0 {
			if oldA < oldB {
				p.LeftOlder++
			}
			if oldB < oldA {
				p.RightOlder++
			}
		}
	}
	return nil
}
