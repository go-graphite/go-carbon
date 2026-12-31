package blockupload

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/prometheus/common/model"
)

const maxMetaBytes = 1 << 20
const blockRange = 24 * time.Hour

type metadata struct {
	ULID       ulid.ULID `json:"ulid"`
	Version    int       `json:"version"`
	MinTime    int64     `json:"minTime"`
	MaxTime    int64     `json:"maxTime"`
	Compaction struct {
		Level   int         `json:"level"`
		Sources []ulid.ULID `json:"sources,omitempty"`
		Parents []struct {
			ULID    ulid.ULID `json:"ulid"`
			MinTime int64     `json:"minTime"`
			MaxTime int64     `json:"maxTime"`
		} `json:"parents,omitempty"`
	} `json:"compaction"`
	Thanos struct {
		Version    int               `json:"version,omitempty"`
		Labels     map[string]string `json:"labels,omitempty"`
		Downsample struct {
			Resolution int64 `json:"resolution"`
		} `json:"downsample"`
		Files []blockFile `json:"files,omitempty"`
	} `json:"thanos"`
}

type blockFile struct {
	Path string `json:"rel_path"`
	Size int64  `json:"size_bytes,omitempty"`
}

func readMetadata(w http.ResponseWriter, r *http.Request, id ulid.ULID, now time.Time, retention time.Duration, cutover int64) ([]byte, bool) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxMetaBytes))
	if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
		http.Error(w, "The block metadata was too large (maximum size allowed is 1048576 bytes)", http.StatusRequestEntityTooLarge)
		return nil, false
	}
	var m metadata
	if err != nil || json.Unmarshal(raw, &m) != nil {
		http.Error(w, "malformed request body", http.StatusBadRequest)
		return nil, false
	}
	if status, msg := m.validate(now, retention); status != 0 {
		http.Error(w, msg, status)
		return nil, false
	}
	if cutover != 0 && m.MinTime < cutover {
		http.Error(w, "block starts before the writable tenant cutover", http.StatusUnprocessableEntity)
		return nil, false
	}
	m.ULID = id
	m.Compaction.Parents = nil
	m.Compaction.Sources = []ulid.ULID{id}
	delete(m.Thanos.Labels, "__ingester_id__")
	delete(m.Thanos.Labels, "__org_id__")
	delete(m.Thanos.Labels, "__shard_id__")
	raw, err = json.Marshal(m)
	if err != nil {
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return nil, false
	}
	return raw, true
}

func (m metadata) validate(now time.Time, retention time.Duration) (int, string) {
	if m.Thanos.Downsample.Resolution > 0 {
		return http.StatusBadRequest, "block contains downsampled data"
	}
	for name, value := range m.Thanos.Labels {
		switch name {
		case "__ingester_id__", "__org_id__", "__shard_id__":
		case "__compactor_shard_id__":
			if value != "" && !validShard(value) {
				return http.StatusBadRequest, fmt.Sprintf("invalid __compactor_shard_id__ external label: %q", value)
			}
		default:
			return http.StatusBadRequest, "unsupported external label: " + name
		}
	}
	for _, file := range m.Thanos.Files {
		if file.Path == "meta.json" {
			continue
		}
		if !validBlockFile(file.Path) {
			return http.StatusBadRequest, "file with invalid path: " + file.Path
		}
		if file.Size <= 0 {
			return http.StatusBadRequest, "file with invalid size: " + file.Path
		}
	}
	if m.Version != 1 {
		return http.StatusBadRequest, "version must be 1"
	}
	if m.MinTime < 0 || m.MaxTime < m.MinTime {
		return http.StatusBadRequest, fmt.Sprintf("invalid minTime/maxTime: minTime=%d, maxTime=%d", m.MinTime, m.MaxTime)
	}
	end := time.UnixMilli(m.MaxTime).UTC()
	if m.MaxTime > now.UnixMilli() {
		return http.StatusBadRequest, fmt.Sprintf("block time(s) greater than the present: minTime=%d (%s), maxTime=%d (%s)",
			m.MinTime, time.UnixMilli(m.MinTime).UTC().Format(time.RFC3339), m.MaxTime, end.Format(time.RFC3339))
	}
	if retention > 0 && end.Before(now.Add(-retention)) {
		return http.StatusUnprocessableEntity, fmt.Sprintf("block max time (%s) older than retention period", end)
	}
	if d := m.MaxTime - m.MinTime; d > blockRange.Milliseconds() {
		return http.StatusUnprocessableEntity, fmt.Sprintf("block duration (%s) is larger than max configured compactor time range (%s)",
			model.Duration(time.Duration(d)*time.Millisecond), model.Duration(blockRange))
	}
	if m.MaxTime > (m.MinTime/blockRange.Milliseconds()+1)*blockRange.Milliseconds() {
		return http.StatusUnprocessableEntity, fmt.Sprintf("block time range crosses boundary of configured compactor time range (%s)", model.Duration(blockRange))
	}
	return 0, ""
}

func validShard(value string) bool {
	index, total, ok := strings.Cut(value, "_of_")
	i, iErr := strconv.ParseUint(index, 10, 64)
	n, nErr := strconv.ParseUint(total, 10, 64)
	return ok && iErr == nil && nErr == nil && i > 0 && i <= n
}

func validBlockFile(path string) bool {
	if path == "index" {
		return true
	}
	segment, ok := strings.CutPrefix(path, "chunks/")
	if !ok || len(segment) != 6 {
		return false
	}
	for _, c := range segment {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func uploadTenant(r *http.Request) (string, int, string) {
	raw := r.Header.Get("X-Scope-OrgID")
	if raw == "" {
		return "", http.StatusUnauthorized, "no org id"
	}
	ids := strings.Split(raw, "|")
	slices.Sort(ids)
	ids = slices.Compact(ids)
	for _, id := range ids {
		if err := ValidateTenant(id); err != nil {
			return "", http.StatusUnauthorized, err.Error()
		}
	}
	if len(ids) != 1 {
		return "", http.StatusUnprocessableEntity, fmt.Sprintf("too many tenant IDs present in the request. max: 1 actual: %d", len(ids))
	}
	return ids[0], 0, ""
}

// ValidateTenant checks the spelling used by the upload protocol and allowlist.
func ValidateTenant(id string) error {
	if id == "" {
		return fmt.Errorf("no org id")
	}
	for i := range len(id) {
		c := id[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("!*.()'_-", rune(c))) {
			return fmt.Errorf("tenant ID '%s' contains unsupported character '%c'", id, c)
		}
	}
	if len(id) > 150 {
		return fmt.Errorf("tenant ID is too long: max 150 characters")
	}
	if id == "." || id == ".." {
		return fmt.Errorf("tenant ID is '.' or '..'")
	}
	return nil
}
