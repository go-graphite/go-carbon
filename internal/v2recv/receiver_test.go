package v2recv

import (
	"errors"
	"io"
	"math"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/v2wire"

	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-carbon/receiver/parse"
	"github.com/go-graphite/go-carbon/receiver/stream/codec"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func listener(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	return l
}

func connect(t *testing.T, s *Server) *net.TCPConn {
	t.Helper()
	c, err := net.DialTCP("tcp4", nil, s.Addr().(*net.TCPAddr))
	check(t, err)
	check(t, c.SetDeadline(time.Now().Add(4*time.Second)))
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func finish(t *testing.T, c *net.TCPConn) {
	t.Helper()
	check(t, c.CloseWrite())
	wire, err := io.ReadAll(c)
	check(t, err)
	if len(wire) != 0 {
		t.Fatalf("Graphite TCP returned unexpected bytes: %q", wire)
	}
}

func TestPlaintextAcceptanceMatchesClassic(t *testing.T) {
	lines := []string{
		"fixture.metric 1 1730000000\n", " fixture.metric -0 1.99 \r\n",
		"fixture.metric;tag=value +Inf 3\r\n", "fixture.metric -Inf -5\n",
		"fixture.metric 0x1.fp+2 +Inf\n", "fixture.metric 5e-324 1e15\n",
		"fixture.metric 1 -Inf\n", "fixture.metric 1 18446744073709551616\n",
		"fixture.metric 1e999 10\n", "fixture.metric NaN 12\n", "fixture.metric 1 NaN\n",
		"fixture.metric\t1 2\n", "fixture.metric  1 2\n", "fixture.metric 2 3 extra\n",
		"fixture.metric 1\n", "bad\n", "\n", "\r\n", "   \n",
		strings.Repeat("x", readBuffer+17) + " 13 14\r\n",
		"fixture.after.long 6 13\n",
	}
	type observed struct {
		name string
		bits uint64
		ts   int64
	}
	var want, got []observed
	var invalid uint64
	for _, line := range lines {
		name, value, ts, err := parse.PlainLine([]byte(line))
		if err != nil {
			invalid++
		} else {
			want = append(want, observed{string(name), math.Float64bits(value), ts})
		}
	}
	s := Start(listener(t), nil, func(batch []Point, _ *Receipt) (Result, error) {
		for _, p := range batch {
			got = append(got, observed{p.Name, math.Float64bits(p.Value), p.Timestamp})
		}
		return Result{Applied: uint64(len(batch))}, nil
	})
	t.Cleanup(func() { check(t, s.Close()) })
	c := connect(t, s)
	wire := strings.Join(lines, "") + "fixture.unterminated 1 2"
	for start := 0; start < len(wire); {
		end := min(start+307, len(wire))
		_, err := io.WriteString(c, wire[start:end])
		check(t, err)
		start = end
	}
	finish(t, c)
	check(t, s.Close())
	if !reflect.DeepEqual(got, want) || s.Stats() != (Stats{Applied: uint64(len(want)), ParseErrors: invalid, PartialLines: 1}) {
		t.Fatalf("plaintext observed %d points, want %d, stats %+v", len(got), len(want), s.Stats())
	}
}

func TestRelayFramesAcrossReads(t *testing.T) {
	for _, flags := range []byte{0, codec.FlagZstd} {
		var got []Point
		s := Start(listener(t), nil, func(batch []Point, _ *Receipt) (Result, error) {
			got = append(got, batch...)
			return Result{Applied: uint64(len(batch))}, nil
		})
		encoder, err := codec.NewEncoder(codec.Options{Flags: flags})
		check(t, err)
		want := []Point{
			{Name: "fixture.tagged;tag=value", Point: points.Point{Value: math.Copysign(0, -1), Timestamp: 12}},
			{Name: "fixture.other", Point: points.Point{Value: 3, Timestamp: 13}},
		}
		wire, err := codec.AppendPreamble(nil, flags)
		check(t, err)
		for _, p := range want {
			check(t, encoder.Add([]byte(p.Name), p.Value, p.Timestamp))
			wire, err = encoder.Flush(wire)
			check(t, err)
		}
		encoder.Close()
		c := connect(t, s)
		for _, b := range wire {
			_, err := c.Write([]byte{b})
			check(t, err)
		}
		finish(t, c)
		check(t, s.Close())
		if !reflect.DeepEqual(want, got) || !math.Signbit(got[0].Value) {
			t.Fatalf("relay points: %+v", got)
		}
	}
}

func TestCloseDrainsAndJoinsConnections(t *testing.T) {
	entered, unblock := make(chan struct{}), make(chan struct{})
	release := unblock
	s := Start(listener(t), nil, func(batch []Point, _ *Receipt) (Result, error) {
		close(entered)
		<-release
		return Result{Applied: uint64(len(batch))}, nil
	})
	c := connect(t, s)
	defer func() {
		if unblock != nil {
			close(unblock)
		}
		check(t, s.Close())
	}()
	_, err := io.WriteString(c, "fixture.metric 2 10\n")
	check(t, err)
	select {
	case <-entered:
	case <-time.After(4 * time.Second):
		t.Fatal("handler did not reach sink")
	}
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	select {
	case <-s.Done():
		t.Fatal("listener stopped before its sink drained")
	default:
	}
	close(unblock)
	unblock = nil
	check(t, <-closed)
	if _, err := c.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("connection left open or unexpected read error: %v", err)
	}
	if s.Stats().Applied != 1 || len(s.conns) != 0 {
		t.Fatalf("drain left handlers or lost a point: %+v", s.Stats())
	}
}

func TestRelayBatchBoundsRepeatedLongName(t *testing.T) {
	name := strings.Repeat("x", readBuffer/2)
	const count = 97
	encoder, err := codec.NewEncoder(codec.Options{})
	check(t, err)
	defer encoder.Close()
	for j := range count {
		check(t, encoder.Add([]byte(name), 2, int64(j+1)))
	}
	wire, err := codec.AppendPreamble(nil, 0)
	check(t, err)
	wire, err = encoder.Flush(wire)
	check(t, err)

	got := 0
	s := Start(listener(t), nil, func(batch []Point, _ *Receipt) (Result, error) {
		nameBytes := 0
		for _, p := range batch {
			got++
			if p.Name != name || p.Timestamp != int64(got) || p.Value != 2 {
				return Result{}, errors.New("point changed in bounded batch")
			}
			nameBytes += len(p.Name)
		}
		if nameBytes > readBuffer {
			return Result{}, errors.New("application exceeded name-byte bound")
		}
		return Result{Applied: uint64(len(batch))}, nil
	})
	t.Cleanup(func() { check(t, s.Close()) })
	c := connect(t, s)
	_, err = c.Write(wire)
	check(t, err)
	finish(t, c)
	check(t, s.Close())
	if s.Stats().Applied != count || got != count {
		t.Fatalf("applied %d/%d points, stats %+v", got, count, s.Stats())
	}
}

func TestAcknowledgedRequestRejectsMalformedLine(t *testing.T) {
	key := make([]byte, v2wire.MinKeyBytes)
	s := Start(listener(t), key, func(batch []Point, _ *Receipt) (Result, error) {
		return Result{Applied: uint64(len(batch))}, nil
	})
	t.Cleanup(func() { check(t, s.Close()) })
	f := v2wire.Frame{Kind: v2wire.Data,
		Position: v2wire.Position{Stream: [16]byte{1}, Sequence: 1},
		Body:     []byte("fixture.metric 2 10\nbad\n")}
	c := connect(t, s)
	check(t, v2wire.Write(c, f, key))
	if _, err := v2wire.Read(c, key); !errors.Is(err, io.EOF) {
		t.Fatalf("malformed frame read: %v", err)
	}
	f.Body = []byte("fixture.metric 2 10\n")
	valid := connect(t, s)
	check(t, v2wire.Write(valid, f, key))
	ack, err := v2wire.Read(valid, key)
	check(t, err)
	if ack.Kind != v2wire.Ack || s.Stats() != (Stats{Applied: 1, ParseErrors: 1}) {
		t.Fatalf("malformed frame applied data: receipt %+v, stats %+v", ack, s.Stats())
	}
}
