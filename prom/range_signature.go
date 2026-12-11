package prom

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"unicode/utf8"

	"github.com/prometheus/prometheus/model/labels"
)

// Include the header name and delimiters in the metadata budget.
const maxRangeInfoBytes = 8192

func rangeInfoNameSize(name string) int {
	return len(SelectRangeRateInfoHeader) + 4 + base64.RawURLEncoding.EncodedLen(len(name))
}

var ErrSelectRangeSignature = errors.New("invalid select range result signature")

// SignSelectRangeResult binds the checked request, source counts and exact
// result floats to the key the backend advertises in its capabilities. The
// grouped format also binds the contributor runs in group response order.
func SignSelectRangeResult(ctx context.Context, req SelectRequest, rows []SelectSeries, result RangeResult, key ed25519.PrivateKey) (string, error) {
	if len(key) != ed25519.PrivateKeySize {
		return "", ErrSelectRangeSignature
	}
	digest, err := selectRangeDigest(ctx, req, rows, result)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(ed25519.Sign(key, digest)), nil
}

// ValidateSelectRangeResult verifies a signed result against the request,
// counts and decoded range rows. Expand any packed or XOR samples before
// validating, and use the key negotiated with that backend.
func ValidateSelectRangeResult(ctx context.Context, req SelectRequest, rows []SelectSeries, result RangeResult, publicKey string) error {
	if len(publicKey) != 2*ed25519.PublicKeySize || len(result.Signature) != 2*ed25519.SignatureSize {
		return ErrSelectRangeSignature
	}
	key, keyErr := hex.DecodeString(publicKey)
	signature, sigErr := hex.DecodeString(result.Signature)
	if keyErr != nil || sigErr != nil {
		return ErrSelectRangeSignature
	}
	digest, err := selectRangeDigest(ctx, req, rows, result)
	if err != nil {
		return err
	}
	if !ed25519.Verify(key, digest, signature) {
		return ErrSelectRangeSignature
	}
	return nil
}

func selectRangeDigest(ctx context.Context, req SelectRequest, rows []SelectSeries, result RangeResult) ([]byte, error) {
	w, ok := rangeWindows(req)
	grouped := req.Aggregate.Op != AggregateNone
	if !ok || grouped && !canGroupRange(req.Aggregate, w) ||
		result.Series < int64(len(rows)) || !grouped && result.Series != int64(len(rows)) ||
		result.Series > maxRangeCells || result.Samples < result.Series {
		return nil, ErrSelectRangeSignature
	}
	h := sha256.New()
	var groups map[string]struct{}
	var labelKey []byte
	if grouped {
		h.Write([]byte("carbon-select-range-groups-v1"))
		groups = make(map[string]struct{}, len(rows))
	} else {
		h.Write([]byte("carbon-select-range-v1"))
	}
	var buf [16]byte
	writeInt := func(v int64) {
		binary.LittleEndian.PutUint64(buf[:8], uint64(v))
		h.Write(buf[:8])
	}
	request := EncodeSelectRequest(req)
	writeInt(int64(len(request)))
	h.Write(request)
	writeInt(result.Series)
	writeInt(result.Samples)
	if req.RangeRateInfo {
		if int64(len(result.RateInfoNames)) > result.Series {
			return nil, ErrSelectRangeSignature
		}
		writeInt(int64(len(result.RateInfoNames)))
		var bytes int
		for i, name := range result.RateInfoNames {
			bytes += rangeInfoNameSize(name)
			if bytes > maxRangeInfoBytes || !utf8.ValidString(name) || !counterNeedsAnnotation(name) ||
				i > 0 && result.RateInfoNames[i-1] >= name {
				return nil, ErrSelectRangeSignature
			}
			writeInt(int64(len(name)))
			h.Write([]byte(name))
		}
	} else if len(result.RateInfoNames) != 0 {
		return nil, ErrSelectRangeSignature
	}
	cells := 0
	for i, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if row.Packed != nil || len(row.XORChunks) != 0 || len(row.Samples) > maxRangeSteps ||
			!validRangeOrder(row.RangeOrder, grouped, len(row.Samples), result.Series) ||
			!grouped && i != 0 && labels.Compare(rows[i-1].Labels, row.Labels) >= 0 {
			return nil, ErrSelectRangeSignature
		}
		cells += 1 + len(row.Samples)
		if cells > maxRangeCells {
			return nil, ErrSelectRangeSignature
		}
		if grouped {
			labelKey = row.Labels.Bytes(labelKey)
			key := string(labelKey)
			if _, duplicate := groups[key]; duplicate {
				return nil, ErrSelectRangeSignature
			}
			groups[key] = struct{}{}
			writeInt(int64(len(row.RangeOrder)))
			for _, entry := range row.RangeOrder {
				writeInt(int64(entry))
			}
		}
		writeInt(int64(row.Labels.Len()))
		row.Labels.Range(func(label labels.Label) {
			writeInt(int64(len(label.Name)))
			h.Write([]byte(label.Name))
			writeInt(int64(len(label.Value)))
			h.Write([]byte(label.Value))
		})
		writeInt(int64(len(row.Samples)))
		var last int64
		for j, p := range row.Samples {
			t := p.Timestamp
			if t < w.start || t > w.end || w.step > 0 && (t-w.start)%w.step != 0 ||
				j != 0 && t <= last || p.Histogram != nil || p.StartTimestamp != 0 {
				return nil, ErrSelectRangeSignature
			}
			binary.LittleEndian.PutUint64(buf[:8], uint64(t))
			binary.LittleEndian.PutUint64(buf[8:], math.Float64bits(p.Value))
			h.Write(buf[:])
			last = t
		}
	}
	return h.Sum(nil), ctx.Err()
}
