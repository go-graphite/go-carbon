package filestamp

import (
	"errors"
	"os"
	"reflect"
	"syscall"
)

// Stamp identifies an already checksummed and synced staging file. Ctime
// catches ordinary writes even when a tool restores the original mtime.
type Stamp struct {
	Size   int64  `json:"size"`
	Mtime  int64  `json:"mtime_ns"`
	Ctime  int64  `json:"ctime_ns"`
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
}

// FromInfo records a regular file's identity and modification times.
func FromInfo(info os.FileInfo) (Stamp, error) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.Mode().IsRegular() {
		return Stamp{}, errors.New("staging file identity is unavailable")
	}
	// Go exposes the same Unix change time as Ctim on Linux and Ctimespec on
	// Darwin. Reflection here is once per file, outside the streaming hot path.
	value := reflect.ValueOf(stat).Elem()
	change := value.FieldByName("Ctim")
	if !change.IsValid() {
		change = value.FieldByName("Ctimespec")
	}
	if !change.IsValid() {
		return Stamp{}, errors.New("staging file change time is unavailable")
	}
	ctime := change.FieldByName("Sec").Int()*1e9 + change.FieldByName("Nsec").Int()
	return Stamp{info.Size(), info.ModTime().UnixNano(), ctime, uint64(stat.Dev), uint64(stat.Ino)}, nil
}

// CheckReadOnly compares the open staging file with the synced receipt.
// Check permissions too: making the file writable can fall in the same
// filesystem clock tick as the receipt's change time.
func (s Stamp) CheckReadOnly(f *os.File) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	current, err := FromInfo(info)
	if err != nil {
		return err
	}
	if current != s || info.Mode().Perm()&0222 != 0 {
		return errors.New("received move file changed since checksum")
	}
	return nil
}
