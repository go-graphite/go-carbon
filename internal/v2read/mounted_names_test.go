package v2read

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

func TestSortMountedNames(t *testing.T) {
	prefix := strings.Repeat("shared.graphite.path.", 64)
	names := []string{"", "\x00", "\xff", prefix}
	for i := range 512 {
		name := fmt.Sprintf("%s%s.%03d", prefix, string([]byte{byte(i)}), i)
		names = append(names, name, name, name[:len(prefix)+1])
	}
	for i := range 128 {
		// Nested prefixes keep one branch large enough to hit the depth cap.
		names = append(names, prefix+strings.Repeat("p", i))
	}
	random := rand.New(rand.NewPCG(42, 17))
	random.Shuffle(len(names), func(i, j int) { names[i], names[j] = names[j], names[i] })
	want := slices.Clone(names)
	slices.Sort(want)
	sortMountedNames(names, 0, mountedSortMaxPartitions)
	if !slices.Equal(names, want) {
		t.Fatal("mounted names differ from standard lexical order")
	}
}
