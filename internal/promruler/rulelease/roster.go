package rulelease

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Roster is a snapshot of live processes. Placement is advisory until the
// chosen process acquires the group's epoch.
type Roster struct {
	Self        string
	Members     []string
	RuntimeURLs map[string]string
}

func (r Roster) Prefers(key string) bool {
	var best [sha256.Size]byte
	var owner string
	for _, member := range r.Members {
		score := sha256.Sum256([]byte(member + "/" + key))
		cmp := bytes.Compare(score[:], best[:])
		if owner == "" || cmp > 0 || (cmp == 0 && member < owner) {
			best, owner = score, member
		}
	}
	return owner != "" && owner == r.Self
}

func (c *Local) Heartbeat(ctx context.Context) (Roster, error) {
	roster := Roster{Self: c.owner}
	dir := filepath.Join(c.dir, "members")
	err := withLock(ctx, filepath.Join(dir, "roster.lock"), true, func() error {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		now := c.now()
		var selfExpiry time.Time
		for _, entry := range entries {
			// A killed writer can leave an unpublished heartbeat behind.
			if member, ok := strings.CutSuffix(entry.Name(), ".json.new"); ok && validMember(member) {
				if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil {
					return err
				}
				continue
			}
			member, ok := strings.CutSuffix(entry.Name(), ".json")
			if !ok || !validMember(member) {
				continue
			}
			file := filepath.Join(dir, entry.Name())
			var expiry time.Time
			if err := readRecord(file, &expiry); err != nil {
				return err
			}
			if expiry.IsZero() {
				return fmt.Errorf("invalid heartbeat for %q", member)
			}
			switch {
			case member == c.owner:
				selfExpiry = expiry
			case now.Before(expiry):
				roster.Members = append(roster.Members, member)
			default:
				if err := os.Remove(file); err != nil {
					return err
				}
			}
		}
		if selfExpiry.Sub(now) <= c.ttl/2 {
			if err := saveRecord(filepath.Join(dir, c.owner+".json"), now.Add(c.ttl)); err != nil {
				return err
			}
		}
		roster.Members = append(roster.Members, c.owner)
		return nil
	})
	return roster, err
}

func (c *Local) Leave(ctx context.Context) error {
	dir := filepath.Join(c.dir, "members")
	return withLock(ctx, filepath.Join(dir, "roster.lock"), true, func() error {
		err := os.Remove(filepath.Join(dir, c.owner+".json"))
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	})
}

func validMember(member string) bool {
	return len(member) > 0 && len(member) <= 64 && strings.Trim(member, "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567") == ""
}
