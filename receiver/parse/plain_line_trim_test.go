package parse

import (
	"bytes"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"testing"
)

func TestPlainLineTrimDifferential(t *testing.T) {
	// bytes.Trim is the old boundary oracle. Tabs, NULs and non-ASCII bytes
	// must not silently join the accepted whitespace set.
	padding := []string{"", " ", "\r", "\n", " \r\n \n\r ", "\t", "\x00", "\xc2\xa0", "\xff"}
	for _, body := range []string{"metric.name -0 1794800000", "metric 1.25 1794800000.5", "metric NaN 1", "", "metric  1 2"} {
		for _, left := range padding {
			for _, right := range padding {
				checkPlainLine(t, left+body+right)
			}
		}
	}
}

func TestPlainLineTimestampDifferential(t *testing.T) {
	for _, stamp := range []string{
		"0", "000000000000001", "0000000000000001", "1794800000", "999999999999999", "1000000000000000",
		"9007199254740991", "9007199254740992", "9007199254740993",
		"9223372036854774784", "9223372036854775807", "9223372036854775808", "18446744073709551616",
		"-9223372036854775808", "-9223372036854777856",
		"-1", "-0", "+17", "-1794800000.9", "1794800000.9", ".5", "1.", "1e9", "1e-999",
		"0x1.8p10", "1_794_800_000", "+Inf", "-Inf", "Infinity", "NaN", "1e999",
		"", " 1", "123 \r\n", "123\t", "123 xyz", ":123", "1:23", "123:", "12/3", "12\x003", "１２３",
	} {
		checkPlainLine(t, "metric.name -0 "+stamp+"\r\n")
	}

	rng := rand.New(rand.NewPCG(42, 17))
	values := []string{"-0", "1.25", "+Inf", "2e-7", "NaN", ""}
	padding := []string{"", " ", "\r", "\n", " \r\n"}
	for i := range 10_000 {
		var digits [32]byte
		stamp := digits[:1+rng.IntN(len(digits))]
		for j := range stamp {
			stamp[j] = '0' + byte(rng.IntN(10))
		}
		prefix := padding[rng.IntN(len(padding))] + "metric." + strconv.Itoa(i) + " " + values[rng.IntN(len(values))] + " "
		suffix := padding[rng.IntN(len(padding))]
		checkPlainLine(t, prefix+string(stamp)+suffix)
		stamp[rng.IntN(len(stamp))] = byte(rng.IntN(256))
		checkPlainLine(t, prefix+string(stamp)+suffix)
		checkPlainLine(t, prefix+strconv.FormatFloat(math.Float64frombits(rng.Uint64()), 'g', -1, 64)+suffix)
	}
}

func checkPlainLine(t *testing.T, input string) {
	t.Helper()
	line := []byte(input)
	wantName, wantValue, wantTime, wantErr := referencePlainLine(line)
	name, value, timestamp, err := PlainLine(line)
	if !bytes.Equal(name, wantName) || math.Float64bits(value) != math.Float64bits(wantValue) || timestamp != wantTime ||
		(err == nil) != (wantErr == nil) || err != nil && err.Error() != wantErr.Error() {
		t.Fatalf("line %q changed: (%q, %v, %d, %v), want (%q, %v, %d, %v)", line, name, value, timestamp, err, wantName, wantValue, wantTime, wantErr)
	}
}

// Freeze the original parser so optimized paths preserve its input semantics.
func referencePlainLine(p []byte) ([]byte, float64, int64, error) {
	p = bytes.Trim(p, " \n\r")

	i1 := bytes.IndexByte(p, ' ')
	if i1 < 1 {
		return nil, 0, 0, fmt.Errorf("bad message: %#v", string(p))
	}

	i2 := bytes.IndexByte(p[i1+1:], ' ')
	if i2 < 1 {
		return nil, 0, 0, fmt.Errorf("bad message: %#v", string(p))
	}
	i2 += i1 + 1

	i3 := len(p)

	value, err := strconv.ParseFloat(unsafeString(p[i1+1:i2]), 64)
	if err != nil || math.IsNaN(value) {
		return nil, 0, 0, fmt.Errorf("bad message: %#v", string(p))
	}

	tsf, err := strconv.ParseFloat(unsafeString(p[i2+1:i3]), 64)
	if err != nil || math.IsNaN(tsf) {
		return nil, 0, 0, fmt.Errorf("bad message: %#v", string(p))
	}

	return p[:i1], value, int64(tsf), nil
}
