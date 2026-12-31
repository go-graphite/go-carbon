package v2dict

// committedIDs walks the immutable ID ranges of a single scope in order.
// Keep the dictionary read-locked while using it.
type committedIDs struct {
	key    []byte
	levels []*level
}

func (it *committedIDs) lookup(id uint32) (string, bool, error) {
	for len(it.levels) != 0 {
		l := it.levels[0]
		if s, ok := l.findScope(it.key); ok {
			if id < s.base {
				return "", false, nil
			}
			if id-s.base < s.count {
				name, err := l.lookupID(s, id)
				return name, err == nil, err
			}
		}
		it.levels = it.levels[1:]
	}
	return "", false, nil
}
