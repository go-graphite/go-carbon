package tcp

import (
	"bufio"
	"io"
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/zap"
)

// spec: Reading 1 plaintext metric line that fits in the TCP receive buffer makes 0 heap allocations.
func TestPerfBufferedPlainLine(t *testing.T) {
	const line = "perf.fixture 1 1700000000\n"
	source := strings.NewReader(line)
	buffer := bufio.NewReader(source)
	if got := testing.AllocsPerRun(100, func() {
		source.Reset(line)
		buffer.Reset(source)
		message, err := readPlainLine(buffer)
		if err != nil || string(message) != line {
			t.Fatalf("line = %q, err = %v", message, err)
		}
	}); got != 0 {
		t.Fatalf("reading a buffered line allocated %g objects, want 0", got)
	}
}

type perfPlainConn struct {
	net.Conn
	remaining int
	deadlines []time.Time
}

func (conn *perfPlainConn) Read(dst []byte) (int, error) {
	if conn.remaining == 0 {
		return 0, io.EOF
	}
	time.Sleep(time.Second)
	conn.remaining--
	return copy(dst, "deadline.fixture 1 1700000000\n"), nil
}

func (conn *perfPlainConn) Close() error { return nil }

func (conn *perfPlainConn) SetReadDeadline(deadline time.Time) error {
	conn.deadlines = append(conn.deadlines, deadline)
	return nil
}

// spec: A plaintext TCP connection reading 1 line per second for 32 seconds sets its 2-minute deadline 2 times.
func TestPerfPlainReadDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &perfPlainConn{remaining: 32}
		receiver := TCP{decompressor: newDecompressor(""), logger: zap.NewNop()}
		receiver.Stoppable.Start()
		defer receiver.Stoppable.Stop()
		received := 0
		pointOut := func([]byte, float64, int64) { received++ }
		receiver.pointOut.Store(&pointOut)
		start := time.Now()
		receiver.handlePlain(conn, nil, nil)
		if received != 32 {
			t.Fatalf("read %d points, want 32", received)
		}
		if len(conn.deadlines) != 2 || conn.deadlines[0].Sub(start) != 2*time.Minute || conn.deadlines[1].Sub(start) != 2*time.Minute+31*time.Second {
			t.Fatalf("unexpected connection deadlines: %v (started at %v)", conn.deadlines, start)
		}
	})
}
