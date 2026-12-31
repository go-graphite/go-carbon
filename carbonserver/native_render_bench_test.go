package carbonserver

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2read"
)

func BenchmarkNativeRender(b *testing.B) {
	month := time.Date(2024, time.February, 1, 0, 0, 0, 0, time.UTC).Unix()
	now := month + 121
	dir, _, metrics := makeNativeReadFixture(b, now, month)
	owner, err := v2core.OpenReadOnly(b.Context(), dir)
	requireNativeRead(b, err)
	b.Cleanup(func() { requireNativeRead(b, owner.Close()) })
	reader, err := v2read.New(b.Context(), owner)
	requireNativeRead(b, err)
	b.Cleanup(func() { requireNativeRead(b, reader.Close()) })
	handler := NewNativeReadHandler(reader, func() time.Time { return time.Unix(now, 0) }, true)

	for _, tc := range []struct {
		name, format string
		archive      int
		slots        int64
	}{
		{name: "Fine64JSON", format: "json", archive: 0, slots: 64},
		{name: "Coarse32JSON", format: "json", archive: 1, slots: 32},
		{name: "Coarse32Protobuf", format: "carbonapi_v2_pb", archive: 2, slots: 32},
	} {
		b.Run(tc.name, func(b *testing.B) {
			paths := make([]string, 0, 16)
			for _, m := range metrics[:cap(paths)] {
				r := m.grid[tc.archive]
				from := month
				if tc.archive > 0 {
					from = now - int64(m.grid[tc.archive-1].MaxRetention()) - 8*int64(r.Step)
				}
				until := from + tc.slots*int64(r.Step)
				paths = append(paths, fmt.Sprintf("/render/?target=%s&format=%s&from=%d&until=%d", m.name, tc.format, from, until))
			}
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, paths[i], nil))
				if w.Code != http.StatusOK {
					b.Fatalf("Render returned %d: %s", w.Code, w.Body)
				}
				i = (i + 1) % len(paths)
			}
		})
	}
}
