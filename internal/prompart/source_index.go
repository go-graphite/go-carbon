package prompart

// sourceIndexBytes lets the importer own the mapping while retaining the
// Prometheus decoder and its validation.
type sourceIndexBytes []byte

func (b sourceIndexBytes) Len() int                    { return len(b) }
func (b sourceIndexBytes) Range(start, end int) []byte { return b[start:end] }
