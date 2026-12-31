package promcodec

import "testing"

func TestPromBitsGet(t *testing.T) {
	data := []byte{0x9d, 0x47, 0xe9, 0xbe, 0x08, 0x35, 0xca, 0x7f, 0xe4, 0xb9}
	for end := 0; end <= len(data); end++ {
		for start := 0; start <= end*8; start++ {
			for width := -1; width <= 65; width++ {
				r := promBits{data: data[:end], pos: start}
				got := r.get(width)
				if width < 0 || width > 64 || start+width > end*8 {
					if !r.bad || r.pos != start || got != 0 {
						t.Fatalf("length %d, start %d, width %d: invalid read %+v, value %x", end, start, width, r, got)
					}
					continue
				}
				var want uint64
				for i := start; i < start+width; i++ {
					want = want<<1 | uint64(data[i/8]>>(7-i%8)&1)
				}
				if r.bad || r.pos != start+width || got != want {
					t.Fatalf("length %d, start %d, width %d: got %x at %d, want %x at %d", end, start, width, got, r.pos, want, start+width)
				}
			}
		}
	}
}
