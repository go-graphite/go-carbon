package storeinspect

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
)

func checkFormat(format string) error {
	if format != "json" && format != "table" {
		return errors.New("format must be json or table")
	}
	return nil
}
func writeResult(out io.Writer, format string, data any) error {
	if format == "table" {
		return writeTable(out, data)
	}
	return json.NewEncoder(out).Encode(data)
}

// writeTable retains the reference's units, precision and heuristic labels.
func writeTable(out io.Writer, data any) error {
	// Keep the first write error even when a caller's output stream fails midway.
	var writeErr error
	p := func(format string, args ...any) {
		if writeErr == nil {
			_, writeErr = fmt.Fprintf(out, format, args...)
		}
	}
	switch d := data.(type) {
	case diskReport:
		p("| Component | Logical GiB | Allocated GiB |\n|---|---:|---:|\n")
		p("| Live LSM levels | %.2f | — |\n", d.LSM/(1<<30))
		for _, key := range sortedKeys(d.Groups) {
			row := d.Groups[key]
			p("| %s | %.2f | %.2f |\n", key, float64(row.Logical)/(1<<30), float64(row.Allocated)/(1<<30))
		}
		p("| Filesystem used | — | %.2f |\n", float64(d.Used)/(1<<30))
		p("| Filesystem minus accounted | — | %.2f |\n", float64(d.Residual)/(1<<30))
		p("\nTop directories (allocated GiB):\n")
		keys := append([]string(nil), d.topOrder...)
		if len(keys) == 0 {
			keys = sortedKeys(d.Top)
		}
		sort.SliceStable(keys, func(i, j int) bool { return d.Top[keys[i]].Allocated > d.Top[keys[j]].Allocated })
		for _, key := range keys {
			p("%s\t%.3f\n", key, float64(d.Top[key].Allocated)/(1<<30))
		}
	case summary:
		if d.Mode != "ids" {
			return errors.New("table expects disk, ids, replicas or paired_bytes JSON")
		}
		var density []float64
		for _, b := range d.Bins {
			if b.CatalogSets > 0 && b.U+b.T > 0 {
				density = append(density, (b.U+b.T)/float64(b.CatalogSets))
			}
		}
		sort.Float64s(density)
		median := 0.0
		if n := len(density); n > 0 {
			median = density[n/2]
			if n%2 == 0 {
				median = (density[n/2-1] + median) / 2
			}
		}
		p("| ID from | Catalog SET records | u GiB | t GiB | KB/SET | >10x median |\n|---|---:|---:|---:|---:|---|\n")
		for _, b := range d.Bins {
			perSet := (b.U + b.T) / float64(max(uint64(1), b.CatalogSets))
			flag := ""
			if median != 0 && perSet > 10*median {
				flag = "yes"
			}
			p("| %d | %d | %.3f | %.3f | %.1f | %s |\n", b.From, b.CatalogSets, b.U/(1<<30), b.T/(1<<30), perSet/1000, flag)
		}
		p("\nHeuristic only: byte bins are estimates; catalog SETs include old versions. A flagged bin is not proof of unreferenced IDs.\n")
	case replicasReport:
		p("| Membership (input 1/2/3) | Sample names | Estimated names (M) |\n|---|---:|---:|\n")
		for _, key := range sortedKeys(d.Membership) {
			count := d.Membership[key]
			p("| %s | %d | %.3f |\n", key, count, float64(count*d.Mod)/1e6)
		}
	case pairedReport:
		p("| Pair | Names | Left MiB | Right MiB | Left/right older archives |\n|---|---:|---:|---:|---:|\n")
		for _, key := range sortedKeys(d.Pairs) {
			row := d.Pairs[key]
			p("| %s | %d | %.3f | %.3f | %d/%d |\n", key, row.Names, float64(row.LeftBytes)/(1<<20), float64(row.RightBytes)/(1<<20), row.LeftOlder, row.RightOlder)
		}
	default:
		return errors.New("table expects disk, ids, replicas or paired_bytes JSON")
	}
	return writeErr
}
func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
