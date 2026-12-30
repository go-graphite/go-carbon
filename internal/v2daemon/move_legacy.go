package v2daemon

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// A legacy request was published only after PrepareMove had verified every
// immutable file and synced its read index. Import that certificate directly;
// owner catalogs reconcile any activation that preceded the legacy done marker.
func (a *MoveAdmin) importLegacy(id string) error {
	dir := filepath.Join(a.root, id)
	b, e := os.ReadFile(filepath.Join(dir, "request.json"))
	if e != nil {
		return e
	}
	var request MoveRequest
	if e = json.Unmarshal(b, &request); e != nil {
		return e
	}
	if len(request.Parts) == 0 {
		return errors.New("empty legacy move")
	}
	files := make([]MoveFileStatus, 0, len(request.Parts))
	for i, part := range request.Parts {
		if e = part.Descriptor.Validate(); e != nil {
			return e
		}
		name := fmt.Sprintf("%x", part.Descriptor.SHA256)
		path := filepath.Join(dir, name+".sst")
		st, e := os.Stat(path)
		if e != nil {
			return e
		}
		if st.Size() != int64(part.Descriptor.Bytes) {
			return errors.New("legacy move file size changed")
		}
		request.Parts[i].Path = path
		files = append(files, MoveFileStatus{Name: name, Size: st.Size(), Checksum: name})
	}
	if e = a.requireMoveVersion(); e != nil {
		return e
	}
	m := a.newMoveRecord(id, request.Now, files, "verified")
	m.Request = request
	m.PartsDone = m.PartsTotal
	m.BytesDone = m.BytesTotal
	if _, e = os.Stat(filepath.Join(dir, "done")); e == nil {
		m.Done = true
		m.Phase = "done"
		m.Finished = time.Now().UnixNano()
		m.Parts = nil
		m.Request.Parts = nil
		for i := range m.Owners {
			m.Owners[i].State = "active"
			m.Owners[i].PartsDone = m.PartsTotal
			m.Owners[i].PartsTotal = m.PartsTotal
			m.Owners[i].BytesDone = m.BytesTotal
			m.Owners[i].BytesTotal = m.BytesTotal
		}
	} else if !errors.Is(e, os.ErrNotExist) {
		return e
	}
	return a.save(m)
}
