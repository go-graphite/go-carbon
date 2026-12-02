package storeinspect

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

const diskCaveat = "Sequential live observation, not a snapshot. Symlinks and other devices not followed; hardlinks counted once in filesystem traversal order. df residual includes filesystem overhead, open-unlinked files, inaccessible mount contents and scan drift. WAL logical and preallocated bytes differ."
const metricsBudget = 16 << 20

type diskGroup struct {
	Logical   int64 `json:"logical_bytes"`
	Allocated int64 `json:"allocated_bytes"`
	Entries   int64 `json:"entries"`
}
type diskReport struct {
	Type      string                `json:"type"`
	Started   float64               `json:"started"`
	Seconds   float64               `json:"seconds"`
	Root      string                `json:"root"`
	Store     string                `json:"store"`
	Levels    map[string]float64    `json:"levels"`
	LSM       float64               `json:"lsm_bytes"`
	Groups    map[string]*diskGroup `json:"groups"`
	Top       map[string]*diskGroup `json:"top_directories"`
	Used      int64                 `json:"filesystem_used_bytes"`
	Accounted int64                 `json:"accounted_allocated_bytes"`
	Residual  int64                 `json:"filesystem_minus_accounted_bytes"`
	Vanished  int64                 `json:"vanished_files"`
	Visited   int64                 `json:"visited_entries"`
	Caveat    string                `json:"caveat"`
	topOrder  []string
}

// resolvePath follows existing symlinks, retaining nonexistent trailing components
// just as Path.resolve() does. The traversal itself never follows symlinks.
func resolvePath(path string) (string, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(absolute)
	if !errors.Is(err, os.ErrNotExist) {
		return resolved, err
	}
	parent := filepath.Dir(absolute)
	if parent == absolute {
		return "", err
	}
	resolved, err = resolvePath(parent)
	return filepath.Join(resolved, filepath.Base(absolute)), err
}
func beneath(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}
func diskMain(ctx context.Context, args []string, out io.Writer) error {
	f := flag.NewFlagSet("storectl inspect disk", flag.ContinueOnError)
	root := f.String("root", "", "filesystem tree to account (required)")
	store := f.String("store", "", "store directory within root (required)")
	metrics := f.String("metrics-url", "", "optional metrics GET URL containing pebble_level_bytes")
	format := f.String("format", "json", "json or table")
	if err := f.Parse(args); err != nil {
		return err
	}
	if *root == "" || *store == "" || f.NArg() != 0 {
		return errors.New("set -root and -store; no positional arguments")
	}
	if err := checkFormat(*format); err != nil {
		return err
	}
	r, err := accountDisk(ctx, *root, *store, *metrics)
	if err != nil {
		return err
	}
	return writeResult(out, *format, r)
}
func accountDisk(ctx context.Context, root, store, metrics string) (diskReport, error) {
	started := time.Now()
	r := diskReport{Type: "disk", Started: float64(started.UnixNano()) / 1e9, Groups: map[string]*diskGroup{}, Top: map[string]*diskGroup{}, Levels: map[string]float64{}, Caveat: diskCaveat}
	var err error
	r.Root, err = resolvePath(root)
	if err != nil {
		return r, err
	}
	r.Store, err = resolvePath(store)
	if err != nil {
		return r, err
	}
	if !beneath(r.Root, r.Store) {
		return r, errors.New("store must be within root")
	}
	info, err := os.Stat(r.Root)
	if err != nil {
		return r, err
	}
	device := info.Sys().(*syscall.Stat_t).Dev
	seen := map[[2]uint64]bool{}
	var walk func(string) error
	walk = func(path string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		info, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			r.Vanished++
			return nil
		}
		if err != nil {
			return err
		}
		st := info.Sys().(*syscall.Stat_t)
		if st.Dev != device {
			return nil
		}
		r.Visited++
		if r.Visited > 10000000 {
			return errors.New("filesystem entry limit exceeded")
		}
		if len(r.Top) > 100000 {
			return errors.New("top-directory limit exceeded")
		}
		if st.Nlink > 1 && !info.IsDir() {
			identity := [2]uint64{uint64(st.Dev), st.Ino}
			if seen[identity] {
				return nil
			}
			if len(seen) >= 1000000 {
				return errors.New("hardlink identity limit exceeded")
			}
			seen[identity] = true
		}
		rel, err := filepath.Rel(r.Root, path)
		if err != nil {
			return err
		}
		first := strings.SplitN(rel, string(filepath.Separator), 2)[0]
		kind := "other"
		if beneath(r.Store, path) {
			relStore, err := filepath.Rel(r.Store, path)
			if err != nil {
				return err
			}
			switch {
			case strings.HasPrefix(strings.SplitN(relStore, string(filepath.Separator), 2)[0], "metadata-cache-v1"):
				kind = "metadata-cache-v1"
			case filepath.Ext(path) == ".sst" && filepath.Base(path) != ".sst" && info.Mode().IsRegular():
				kind = "sst"
			case filepath.Ext(path) == ".log" && decimalStem(path) && info.Mode().IsRegular():
				kind = "wal"
			default:
				kind = "store-other"
			}
		}
		if r.Groups[kind] == nil {
			r.Groups[kind] = &diskGroup{}
		}
		if r.Top[first] == nil {
			r.Top[first] = &diskGroup{}
			r.topOrder = append(r.topOrder, first)
		}
		for _, group := range []*diskGroup{r.Groups[kind], r.Top[first]} {
			group.Logical += info.Size()
			group.Allocated += st.Blocks * 512
			group.Entries++
		}
		if !info.IsDir() {
			return nil
		}
		fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			return err
		}
		dir := os.NewFile(uintptr(fd), path)
		defer dir.Close()
		for {
			entries, err := dir.ReadDir(128)
			if err != nil && !errors.Is(err, io.EOF) {
				return err
			}
			for _, entry := range entries {
				if err := walk(filepath.Join(path, entry.Name())); err != nil {
					return err
				}
			}
			if errors.Is(err, io.EOF) {
				return nil
			}
		}
	}
	if err := walk(r.Root); err != nil {
		return r, err
	}
	if metrics != "" {
		if err := r.readMetrics(ctx, metrics); err != nil {
			return r, err
		}
	}
	r.Used, err = filesystemUsed(r.Root)
	if err != nil {
		return r, err
	}
	for _, group := range r.Groups {
		r.Accounted += group.Allocated
	}
	r.Residual = r.Used - r.Accounted
	r.Seconds = time.Since(started).Seconds()
	return r, nil
}
func decimalStem(path string) bool {
	stem := strings.TrimSuffix(filepath.Base(path), ".log")
	if stem == "" {
		return false
	}
	for _, c := range stem {
		if !pythonDigit(c) {
			return false
		}
	}
	return true
}

// Python's str.isdigit includes decimal digits and compatibility digits such
// as superscripts and circled numbers. Keep WAL classification identical.
func pythonDigit(c rune) bool {
	if unicode.IsDigit(c) {
		return true
	}
	for _, span := range [][2]rune{
		{0xB2, 0xB3}, {0xB9, 0xB9}, {0x1369, 0x1371}, {0x19DA, 0x19DA},
		{0x2070, 0x2070}, {0x2074, 0x2079}, {0x2080, 0x2089}, {0x2460, 0x2468},
		{0x2474, 0x247C}, {0x2488, 0x2490}, {0x24EA, 0x24EA}, {0x24F5, 0x24FD},
		{0x24FF, 0x24FF}, {0x2776, 0x277E}, {0x2780, 0x2788}, {0x278A, 0x2792},
		{0x10A40, 0x10A43}, {0x10E60, 0x10E68}, {0x11052, 0x1105A}, {0x1F100, 0x1F10A},
	} {
		if c >= span[0] && c <= span[1] {
			return true
		}
	}
	return false
}
func (r *diskReport) readMetrics(ctx context.Context, url string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("metrics HTTP %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, metricsBudget+1))
	if err != nil {
		return err
	}
	if len(raw) > metricsBudget {
		return errors.New("metrics response exceeds 16 MiB")
	}
	if !utf8.Valid(raw) {
		return errors.New("invalid UTF-8 metrics response")
	}
	pattern := regexp.MustCompile(`^pebble_level_bytes\{[^}]*\blevel="([^"]+)"[^}]*\}\s+(\S+)`)
	for _, line := range strings.Split(string(raw), "\n") {
		m := pattern.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		if _, ok := r.Levels[m[1]]; ok {
			return errors.New("multiple metric series for one LSM level")
		}
		v, err := strconv.ParseFloat(m[2], 64)
		if err != nil {
			return err
		}
		r.Levels[m[1]] = v
		r.LSM += v
	}
	if len(r.Levels) == 0 {
		return errors.New("no pebble_level_bytes in metrics response; set --metrics-url")
	}
	return nil
}
