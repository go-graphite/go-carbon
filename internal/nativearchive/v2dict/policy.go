package v2dict

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"slices"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
)

// PolicyBinding associates an admitted dictionary ID with the canonical bytes
// of its immutable application policy.
type PolicyBinding struct {
	NameID
	Definition []byte
}

// BindingDigest commits to the selected IDs, exact names, and policies in a
// placement group. Extra entries elsewhere in the dictionary do not affect it.
func BindingDigest(group string, bindings []PolicyBinding) (string, error) {
	if len(bindings) == 0 {
		return "", errors.New("v2dict: empty policy bindings")
	}
	if _, err := scopeKey(group, 0); err != nil {
		return "", err
	}
	bindings = slices.Clone(bindings)
	slices.SortFunc(bindings, func(a, b PolicyBinding) int { return compareIDs(a.NameID, b.NameID) })
	h := sha256.New()
	h.Write([]byte("go-carbon-v2dict-policy-bindings-v1\x00"))
	var frame [6]byte
	writeField := func(field []byte) {
		binary.BigEndian.PutUint32(frame[:4], uint32(len(field)))
		h.Write(frame[:4])
		h.Write(field)
	}
	writeField([]byte(group))
	for i, b := range bindings {
		if len(b.Name) == 0 || len(b.Name) > maxKeyBytes-len(group)-3 ||
			partsformat.Route(partsformat.ID(b.Name)) != b.VShard ||
			len(b.Definition) == 0 || len(b.Definition) > maxKeyBytes ||
			(i > 0 && compareIDs(bindings[i-1].NameID, b.NameID) == 0) {
			return "", errors.New("v2dict: invalid or duplicate policy binding")
		}
		binary.BigEndian.PutUint16(frame[:2], b.VShard)
		binary.BigEndian.PutUint32(frame[2:], b.ID)
		h.Write(frame[:])
		writeField([]byte(b.Name))
		writeField(b.Definition)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
