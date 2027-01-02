// Checks spec-to-test pairing. Vendored from the spec-pairing skill.
// Change the skill and reinstall this file for fixes.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

const pairingConfigPath = ".agents/spec-pairing.json"

var (
	pairingPrefix        = regexp.MustCompile(`^(?:[A-Z]+-[0-9]+|P[0-9]+:|[0-9]+[.)]|[A-Z][A-Za-z0-9_-]*:)`)
	pairingFence         = regexp.MustCompile("^(`{3,}|~{3,})")
	pairingNode          = regexp.MustCompile(`(?:\.test\.(?:ts|tsx|js|mjs|cjs)|\.spec\.(?:ts|js))$`)
	pairingGo            = regexp.MustCompile(`^func\s+Test[A-Z_0-9]\w*\s*\(\s*\w+\s+\*testing\.T\s*,?\s*\)\s*\{`)
	pairingPython        = regexp.MustCompile(`^(?:async\s+)?def\s+test_\w*\s*\(`)
	pairingRust          = regexp.MustCompile(`^(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?(?:unsafe\s+)?fn\s+\w+\s*\(`)
	pairingRustAttribute = regexp.MustCompile(`^#\[\s*([\w:]+)`)
	pairingIdentifier    = regexp.MustCompile(`^[A-Za-z_$][A-Za-z0-9_$]*$`)
)

type pairingSpec struct{ path, kind string }

type pairingConfig struct {
	specs           []pairingSpec
	configuredSpecs bool
	skip            map[string]bool
	helpers         []string
	caps            map[string]int
}

type pairingLocation struct {
	path string
	line int
}

func (loc pairingLocation) String() string {
	return fmt.Sprintf("%s:%d", loc.path, loc.line)
}

type pairingProblem struct {
	pairingLocation
	message string
}

func pairingRoot() (string, error) {
	if root := os.Getenv("SPEC_PAIRING_ROOT"); root != "" {
		return filepath.Abs(root)
	}
	start, err := os.Getwd()
	if err != nil {
		return "", err
	}
	if _, source, _, ok := runtime.Caller(0); ok && filepath.IsAbs(source) {
		start = filepath.Dir(source)
	}
	fallback := ""
	for directory := start; ; directory = filepath.Dir(directory) {
		if _, err := os.Stat(filepath.Join(directory, ".git")); err == nil {
			return directory, nil
		}
		if fallback == "" {
			for _, name := range []string{pairingConfigPath, "SPEC.md", "docs/spec"} {
				if _, err := os.Stat(filepath.Join(directory, name)); err == nil {
					fallback = directory
					break
				}
			}
		}
		if directory == filepath.Dir(directory) {
			if fallback != "" {
				return fallback, nil
			}
			return start, nil
		}
	}
}

func pairingRead(root, path string) (string, bool, error) {
	data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(path)))
	if errors.Is(err, fs.ErrNotExist) {
		return "", false, nil
	}
	if err == nil && !utf8.Valid(data) {
		err = errors.New("invalid UTF-8")
	}
	return string(data), err == nil, err
}

func pairingRelative(value any) (string, bool) {
	path, ok := value.(string)
	if !ok || strings.ContainsAny(path, "\\\x00") {
		return "", false
	}
	for _, part := range strings.Split(path, "/") {
		if part == "" || part == "." || part == ".." {
			return "", false
		}
	}
	return path, true
}

// pairingCargoTarget reports Cargo's build directory: a target directory beside a Cargo.toml.
func pairingCargoTarget(path, name string) bool {
	if name != "target" {
		return false
	}
	_, err := os.Stat(filepath.Join(filepath.Dir(path), "Cargo.toml"))
	return err == nil
}

func pairingParseConfig(source string) (pairingConfig, bool) {
	config := pairingConfig{
		skip: map[string]bool{".git": true, "vendor": true, "node_modules": true,
			"dist": true, "build": true, ".venv": true},
		helpers: []string{"test", "it"},
		caps:    map[string]int{"behaviour": 25, "performance": 30},
	}
	var fields map[string]any
	if json.Unmarshal([]byte(source), &fields) != nil || fields == nil {
		return config, false
	}
	for field, value := range fields {
		switch field {
		case "specs":
			entries, ok := value.([]any)
			if !ok {
				return config, false
			}
			config.configuredSpecs = true
			seen := make(map[string]bool)
			for _, entry := range entries {
				spec, ok := entry.(map[string]any)
				path, valid := pairingRelative(spec["path"])
				kind, isString := spec["kind"].(string)
				if !ok || len(spec) != 2 || !valid || !isString || config.caps[kind] == 0 || seen[path] {
					return config, false
				}
				seen[path] = true
				config.specs = append(config.specs, pairingSpec{path, kind})
			}
		case "skipDirs", "testHelpers":
			entries, ok := value.([]any)
			if !ok {
				return config, false
			}
			for _, entry := range entries {
				if field == "skipDirs" {
					path, valid := pairingRelative(entry)
					if !valid {
						return config, false
					}
					config.skip[path] = true
				} else {
					name, ok := entry.(string)
					if !ok || !pairingIdentifier.MatchString(name) {
						return config, false
					}
					config.helpers = append(config.helpers, name)
				}
			}
		case "wordCaps":
			caps, ok := value.(map[string]any)
			if !ok {
				return config, false
			}
			for kind, value := range caps {
				limit, ok := value.(float64)
				if !ok || config.caps[kind] == 0 || limit < 1 || limit > 10000 || limit != float64(int(limit)) {
					return config, false
				}
				config.caps[kind] = int(limit)
			}
		default:
			return config, false
		}
	}
	return config, true
}

func pairingDefaultSpecs(root string) ([]pairingSpec, error) {
	specs := []pairingSpec{{"SPEC.md", "behaviour"}}
	entries, err := os.ReadDir(filepath.Join(root, "docs/spec"))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".md") || name == "README.md" {
			continue
		}
		kind := "behaviour"
		if name == "performance.md" {
			kind = "performance"
		}
		specs = append(specs, pairingSpec{"docs/spec/" + name, kind})
	}
	return specs, nil
}

func pairingLanguage(name string) string {
	name = filepath.Base(name)
	switch {
	case strings.HasSuffix(name, "_test.go"):
		return "go"
	case strings.HasSuffix(name, ".rs"):
		return "rust"
	case strings.HasSuffix(name, "_test.py"), strings.HasPrefix(name, "test_") && strings.HasSuffix(name, ".py"):
		return "python"
	case pairingNode.MatchString(name):
		return "node"
	default:
		return ""
	}
}

type pairingOccurrence struct {
	key  string
	line int
}

func pairingRules(spec pairingSpec, source string, wordCap int, problems *[]pairingProblem) []pairingOccurrence {
	var rules []pairingOccurrence
	section, fence := "", ""
	pending := false
	for index, raw := range strings.Split(source, "\n") {
		line := strings.TrimSpace(raw)
		number := index + 1
		report := func(message string) {
			*problems = append(*problems, pairingProblem{pairingLocation{spec.path, number}, message})
		}
		if fence != "" {
			if strings.HasPrefix(line, fence) && strings.Trim(line, fence[:1]) == "" {
				fence = ""
			}
			continue
		}
		switch {
		case pairingFence.MatchString(line):
			fence = pairingFence.FindString(line)
			pending = false
		case strings.HasPrefix(raw, "# "):
			section, pending = "", false
		case strings.HasPrefix(raw, "## "):
			section, pending = strings.TrimSpace(raw[3:]), false
		case strings.HasPrefix(raw, "### "):
			report("use a ## section heading")
			pending = false
		case section != "" && strings.HasPrefix(raw, "- "):
			pending = true
			rule := strings.TrimSpace(raw[2:])
			first, _ := utf8.DecodeRuneInString(rule)
			if !pairingRuleStart(first) {
				report("rule must start with an uppercase letter, digit or backtick")
			}
			if !strings.HasSuffix(rule, ".") {
				report("rule must end with a period")
			}
			if prefix := pairingPrefix.FindString(rule); prefix != "" {
				rest := rule[len(prefix):]
				if !strings.HasSuffix(prefix, ":") || strings.HasPrefix(prefix, "P") && len(prefix) > 1 && prefix[1] >= '0' && prefix[1] <= '9' ||
					rest == "" || !strings.ContainsRune("/0123456789", rune(rest[0])) {
					report("rule must not have an ID or area prefix")
				}
			}
			if len(strings.Fields(rule)) > wordCap {
				report(fmt.Sprintf("rule exceeds %d words", wordCap))
			}
			key := rule
			if spec.kind == "behaviour" {
				key = section + ": " + rule
			}
			rules = append(rules, pairingOccurrence{key, number})
		case line == "":
			pending = false
		case pending:
			report("rule must fit on one line")
			pending = false
		}
	}
	return rules
}

func pairingAttributes(lines []string, index int, prefix string) (int, []string) {
	var attrs []string
	for index < len(lines) && strings.HasPrefix(lines[index], prefix) {
		start, level := index, 0
		var quote rune
		escaped := false
		for index < len(lines) {
			for _, char := range lines[index] {
				switch {
				case escaped:
					escaped = false
				case quote != 0 && char == '\\':
					escaped = true
				case quote != 0:
					if char == quote {
						quote = 0
					}
				case char == '"' || char == '\'':
					quote = char
				case strings.ContainsRune("([{", char):
					level++
				case strings.ContainsRune(")]}", char):
					level--
				}
			}
			index++
			if level <= 0 && quote == 0 {
				break
			}
		}
		attrs = append(attrs, strings.Join(lines[start:index], " "))
	}
	return index, attrs
}

func pairingEligible(lines []string, index int, lang string, calls *regexp.Regexp) bool {
	var attrs []string
	switch lang {
	case "python":
		index, _ = pairingAttributes(lines, index, "@")
	case "rust":
		index, attrs = pairingAttributes(lines, index, "#[")
	}
	if index >= len(lines) {
		return false
	}
	line := lines[index]
	switch lang {
	case "python":
		return pairingPython.MatchString(line)
	case "rust":
		isTest := false
		for _, attr := range attrs {
			if match := pairingRustAttribute.FindStringSubmatch(attr); match != nil {
				switch match[1] {
				case "ignore":
					return false
				case "test", "tokio::test":
					isTest = true
				}
			}
		}
		return isTest && pairingRust.MatchString(line)
	case "go":
		for !strings.Contains(line, "{") && index+1 < len(lines) && lines[index+1] != "" &&
			strings.HasPrefix(line, "func ") && len(line) <= 4096 {
			index++
			line += " " + lines[index]
		}
		return pairingGo.MatchString(line)
	default:
		return calls.MatchString(line)
	}
}

func pairingJSTitle(argument string) (string, bool) {
	if argument == "" || !strings.ContainsRune("'\"`", rune(argument[0])) {
		return "", false
	}
	quote := argument[0]
	var result strings.Builder
	for i := 1; i < len(argument); i++ {
		char := argument[i]
		if char == quote {
			rest := strings.TrimSpace(argument[i+1:])
			return result.String(), rest != "" && strings.ContainsRune(",)", rune(rest[0]))
		}
		if char == '$' && quote == '`' && strings.HasPrefix(argument[i+1:], "{") || char == '\r' || char == '\n' {
			return "", false
		}
		if char == '\\' {
			i++
			if i == len(argument) {
				return "", false
			}
			char = argument[i]
			if char == 'x' || char == 'u' {
				size := 2
				if char == 'u' {
					size = 4
				}
				if i+size >= len(argument) {
					return "", false
				}
				value, err := strconv.ParseUint(argument[i+1:i+1+size], 16, 16)
				if err != nil {
					return "", false
				}
				i += size
				decoded := rune(value)
				if value >= 0xd800 && value <= 0xdbff && strings.HasPrefix(argument[i+1:], `\u`) && i+6 < len(argument) {
					low, err := strconv.ParseUint(argument[i+3:i+7], 16, 16)
					if err == nil && low >= 0xdc00 && low <= 0xdfff {
						decoded = utf16.DecodeRune(decoded, rune(low))
						i += 6
					}
				}
				result.WriteRune(decoded)
				continue
			}
			if index := strings.IndexByte("bfnrtv0", char); index >= 0 {
				char = "\b\f\n\r\t\v\x00"[index]
			}
		}
		result.WriteByte(char)
	}
	return "", false
}

func pairingPairs(path, source, lang string, rules map[string]pairingLocation, calls *regexp.Regexp, problems *[]pairingProblem) []pairingOccurrence {
	lines := strings.Split(source, "\n")
	for i := range lines {
		lines[i] = strings.TrimSpace(lines[i])
	}
	marker := "// spec:"
	if lang == "python" {
		marker = "# spec:"
	}
	var pairs []pairingOccurrence
	marked := make(map[int]bool)
	for index, line := range lines {
		if !strings.HasPrefix(line, marker) {
			continue
		}
		key := strings.TrimSpace(line[len(marker):])
		valid := key != "" && strings.HasPrefix(line, marker+" ")
		attached := pairingEligible(lines, index+1, lang, calls)
		location := pairingLocation{path, index + 1}
		if lang == "node" && attached {
			marked[index+1] = true
		}
		_, known := rules[key]
		switch {
		case !valid:
			*problems = append(*problems, pairingProblem{location, "use a spec marker followed by a space and rule key"})
		case !known:
			*problems = append(*problems, pairingProblem{location, "marker names no rule: " + key})
		}
		if !attached {
			*problems = append(*problems, pairingProblem{location, "marker must directly precede an eligible test"})
		} else if valid && known {
			pairs = append(pairs, pairingOccurrence{key, index + 1})
		}
	}
	if lang == "node" {
		for index, line := range lines {
			call := calls.FindString(line)
			if call == "" || marked[index] {
				continue
			}
			argument := strings.TrimSpace(line[len(call):])
			next := index + 1
			for argument == "" && next < len(lines) {
				argument = lines[next]
				next++
			}
			if argument != "" && strings.ContainsRune("'\"`", rune(argument[len(argument)-1])) && next < len(lines) {
				argument += lines[next]
			}
			if key, valid := pairingJSTitle(argument); valid {
				if _, known := rules[key]; known {
					pairs = append(pairs, pairingOccurrence{key, index + 1})
				}
			}
		}
	}
	sort.Slice(pairs, func(i, j int) bool { return pairs[i].line < pairs[j].line })
	return pairs
}

func pairingCheck(root string) ([]string, error) {
	source, found, err := pairingRead(root, pairingConfigPath)
	if err != nil {
		return nil, err
	}
	if !found {
		source = "{}"
	}
	config, valid := pairingParseConfig(source)
	if !valid {
		return []string{pairingConfigPath + ":1: invalid spec-pairing configuration"}, nil
	}
	if !config.configuredSpecs {
		config.specs, err = pairingDefaultSpecs(root)
		if err != nil {
			return nil, err
		}
	}
	sort.Slice(config.specs, func(i, j int) bool { return config.specs[i].path < config.specs[j].path })
	rules := make(map[string]pairingLocation)
	var problems []pairingProblem
	for _, spec := range config.specs {
		source, exists, err := pairingRead(root, spec.path)
		if err != nil {
			return nil, err
		}
		if !exists {
			continue
		}
		for _, rule := range pairingRules(spec, source, config.caps[spec.kind], &problems) {
			location := pairingLocation{spec.path, rule.line}
			if first, exists := rules[rule.key]; exists {
				problems = append(problems, pairingProblem{location, fmt.Sprintf("duplicate rule (first at %s): %s", first, rule.key)})
			} else {
				rules[rule.key] = location
			}
		}
	}
	if len(rules) == 0 {
		problems = append(problems, pairingProblem{pairingLocation{".", 1}, "no spec rules found"})
	}
	var paths []string
	err = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		skipped := config.skip[entry.Name()] || config.skip[rel] || pairingCargoTarget(path, entry.Name())
		if entry.IsDir() && rel != "." && skipped {
			return filepath.SkipDir
		}
		if entry.Type().IsRegular() && pairingLanguage(entry.Name()) != "" {
			paths = append(paths, rel)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(paths)
	for i, name := range config.helpers {
		config.helpers[i] = regexp.QuoteMeta(name)
	}
	calls := regexp.MustCompile(`^(?:` + strings.Join(config.helpers, "|") + `)\s*\(`)
	tests := make(map[string]pairingLocation)
	for _, path := range paths {
		source, _, err := pairingRead(root, path)
		if err != nil {
			return nil, err
		}
		for _, pair := range pairingPairs(path, source, pairingLanguage(path), rules, calls, &problems) {
			location := pairingLocation{path, pair.line}
			if first, exists := tests[pair.key]; exists {
				problems = append(problems, pairingProblem{location, fmt.Sprintf("duplicate test (first at %s): %s", first, pair.key)})
			} else {
				tests[pair.key] = location
			}
		}
	}
	for key, location := range rules {
		if _, exists := tests[key]; !exists {
			problems = append(problems, pairingProblem{location, "rule has no paired test: " + key})
		}
	}
	sort.Slice(problems, func(i, j int) bool {
		a, b := problems[i], problems[j]
		if a.path != b.path {
			return a.path < b.path
		}
		if a.line != b.line {
			return a.line < b.line
		}
		return a.message < b.message
	})
	messages := make([]string, 0, len(problems))
	for _, problem := range problems {
		messages = append(messages, problem.String()+": "+problem.message)
	}
	return messages, nil
}

func TestSpecPairing(t *testing.T) {
	root, err := pairingRoot()
	if err != nil {
		t.Fatal(".:1: cannot read spec-pairing inputs")
	}
	problems, err := pairingCheck(root)
	if err != nil {
		t.Fatal(".:1: cannot read spec-pairing inputs")
	}
	if len(problems) != 0 {
		t.Fatal("\n" + strings.Join(problems, "\n"))
	}
}

// pairingRuleStart reports whether a rule may begin with first: an uppercase
// letter, a digit or a backtick.
func pairingRuleStart(first rune) bool {
	return unicode.IsUpper(first) || unicode.Is(unicode.Other_Uppercase, first) || first >= '0' && first <= '9' || first == '`'
}
