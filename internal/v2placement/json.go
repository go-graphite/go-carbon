package v2placement

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"
)

const documentLimit = 16 << 20

func decodeJSON(r io.Reader, dst any) error {
	b, err := io.ReadAll(io.LimitReader(r, documentLimit+1))
	if err != nil {
		return err
	}
	if len(b) > documentLimit {
		return fmt.Errorf("placement document exceeds 16 MiB")
	}
	if !utf8.Valid(b) {
		return fmt.Errorf("invalid UTF-8 placement JSON")
	}
	if err := checkSurrogates(b); err != nil {
		return err
	}
	if err := uniqueFields(b); err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	return dec.Decode(dst)
}

// encoding/json replaces an unpaired UTF-16 escape with U+FFFD. Reject it
// before hashing, so other decoders cannot give malformed input a different ID.
func checkSurrogates(b []byte) error {
	for i := 0; i+1 < len(b); i++ {
		if b[i] != '\\' {
			continue
		}
		i++
		if b[i] != 'u' || len(b)-i < 5 {
			continue // The JSON decoder reports invalid escapes and syntax.
		}
		n, err := strconv.ParseUint(string(b[i+1:i+5]), 16, 16)
		if err != nil || n < 0xd800 || n > 0xdfff {
			continue
		}
		if n < 0xdc00 && len(b)-i >= 11 && b[i+5] == '\\' && b[i+6] == 'u' {
			low, err := strconv.ParseUint(string(b[i+7:i+11]), 16, 16)
			if err == nil && low >= 0xdc00 && low <= 0xdfff {
				i += 10
				continue
			}
		}
		return fmt.Errorf("unpaired UTF-16 escape in placement JSON")
	}
	return nil
}

func uniqueFields(b []byte) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var value func() error
	value = func() error {
		t, e := d.Token()
		if e != nil {
			return e
		}
		delim, ok := t.(json.Delim)
		if !ok {
			return nil
		}
		switch delim {
		case '{':
			seen := map[string]bool{}
			for d.More() {
				k, e := d.Token()
				if e != nil {
					return e
				}
				s, ok := k.(string)
				if !ok || s != strings.ToLower(s) {
					return fmt.Errorf("invalid placement JSON field %q", k)
				}
				if seen[s] {
					return fmt.Errorf("duplicate JSON field %v", k)
				}
				seen[s] = true
				if e = value(); e != nil {
					return e
				}
			}
		case '[':
			for d.More() {
				if e = value(); e != nil {
					return e
				}
			}
		default:
			return fmt.Errorf("unexpected JSON delimiter")
		}
		_, e = d.Token()
		return e
	}
	if e := value(); e != nil {
		return e
	}
	if _, e := d.Token(); e != io.EOF {
		return fmt.Errorf("trailing JSON")
	}
	return nil
}
