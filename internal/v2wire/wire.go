// Package v2wire defines bounded, authenticated native intake requests and receipts.
package v2wire

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
)

const (
	Magic       = "\x00GCA1"
	MaxPayload  = 64 << 10
	MinKeyBytes = 32
	Data        = 1
	Ack         = 2
	headerSize  = len(Magic) + 1 + 16 + 8 + 4
)

// Position identifies a request in a persistent producer stream. Each stream
// starts at one and advances only after the producer verifies the receipt.
type Position struct {
	Stream   [16]byte
	Sequence uint64
}

func (p Position) Valid() bool {
	return p.Stream != [16]byte{} && p.Sequence != 0
}

type Frame struct {
	Position
	Kind byte
	Body []byte
}

func (f Frame) valid() bool {
	return f.Position.Valid() &&
		(f.Kind == Data && len(f.Body) > 0 && len(f.Body) <= MaxPayload ||
			f.Kind == Ack && len(f.Body) == sha256.Size)
}

// Acknowledgement binds a receipt to the exact original payload bytes.
func (f Frame) Acknowledgement() Frame {
	digest := sha256.Sum256(f.Body)
	return Frame{Position: f.Position, Kind: Ack, Body: digest[:]}
}

func Write(w io.Writer, f Frame, key []byte) error {
	if len(key) < MinKeyBytes || !f.valid() {
		return errors.New("invalid native intake frame or key")
	}
	b := make([]byte, headerSize, headerSize+len(f.Body)+sha256.Size)
	copy(b, Magic)
	b[5] = f.Kind
	copy(b[6:22], f.Stream[:])
	binary.BigEndian.PutUint64(b[22:30], f.Sequence)
	binary.BigEndian.PutUint32(b[30:34], uint32(len(f.Body)))
	b = append(b, f.Body...)
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(b)
	b = mac.Sum(b)
	for len(b) != 0 {
		n, err := w.Write(b)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

func Read(r io.Reader, key []byte) (Frame, error) {
	var f Frame
	if len(key) < MinKeyBytes {
		return f, errors.New("native intake framing requires a key")
	}
	var header [headerSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return f, err
	}
	n := binary.BigEndian.Uint32(header[30:])
	if string(header[:len(Magic)]) != Magic || n == 0 || n > MaxPayload {
		return f, errors.New("invalid native intake frame header")
	}
	payload := make([]byte, int(n)+sha256.Size)
	if _, err := io.ReadFull(r, payload); err != nil {
		return f, err
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(header[:])
	_, _ = mac.Write(payload[:n])
	if !hmac.Equal(mac.Sum(nil), payload[n:]) {
		return f, errors.New("invalid native intake frame authentication")
	}
	f.Kind, f.Body = header[5], payload[:n:n]
	copy(f.Stream[:], header[6:22])
	f.Sequence = binary.BigEndian.Uint64(header[22:30])
	if !f.valid() {
		return Frame{}, errors.New("invalid native intake frame")
	}
	return f, nil
}
