package tcp

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-carbon/receiver/stream/codec"
	"go.uber.org/zap"
)

type perfStreamSwitchConn struct {
	benchmarkReadConn
	next  []byte
	fence func()
}

func (conn *perfStreamSwitchConn) Read(buffer []byte) (int, error) {
	if conn.Reader.Len() == 0 && conn.next != nil {
		conn.fence()
		conn.Reader.Reset(conn.next)
		conn.next = nil
	}
	return conn.Reader.Read(buffer)
}

// spec: On one open stream, the first 1 point after the capture fence uses the dictionary sink and makes 0 fallback calls.
func TestPerfStreamSinkAdoptionAfterFence(t *testing.T) {
	encoder, err := codec.NewEncoder(codec.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	preamble, err := codec.AppendPreamble(nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	frame := func(prefix []byte, stamp int64) []byte {
		t.Helper()
		if err := encoder.Add([]byte("perf.stream"), 1, stamp); err != nil {
			t.Fatal(err)
		}
		wire, err := encoder.Flush(prefix)
		if err != nil {
			t.Fatal(err)
		}
		return wire
	}
	var captured, dictionary, fallback int
	receiver := &TCP{logger: zap.NewNop(), decompressor: newDecompressor(""), capture: captureFunc(func(data []byte, count int) error {
		captured += count
		return points.ReadBinary(bytes.NewReader(data), func(record *points.Points) {
			if record.Data[0].Timestamp != 1 {
				t.Errorf("capture received timestamp %d after the fence", record.Data[0].Timestamp)
			}
		})
	})}
	receiver.Start()
	defer receiver.Stop()
	connection := &perfStreamSwitchConn{}
	connection.Reader.Reset(frame(preamble, 1))
	connection.next = frame(nil, 2)
	connection.fence = func() {
		receiver.SetStreamPointOut(func(_ []byte, _ float64, stamp int64, _ *any) {
			if stamp != 2 {
				t.Errorf("dictionary sink received timestamp %d", stamp)
			}
			dictionary++
		})
		if err := receiver.SwitchCapture(func(*points.Points) { fallback++ }, func() error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	receiver.HandleConnection(connection)
	if captured != 1 || dictionary != 1 || fallback != 0 {
		t.Fatalf("captured=%d dictionary=%d fallback=%d", captured, dictionary, fallback)
	}
}

type perfCaptureSubmitter struct {
	acks  [2]chan error
	calls int
}

func (*perfCaptureSubmitter) Write([]byte, int) error { panic("unexpected synchronous write") }

func (capture *perfCaptureSubmitter) SubmitCapture(_ []byte, _ int, done chan error) {
	capture.acks[capture.calls] = done
	capture.calls++
	done <- nil
}

// spec: Two consecutive flushes of 1 capture partition reuse the same acknowledgement channel.
func TestPerfCaptureAcknowledgementReuse(t *testing.T) {
	capture := &perfCaptureSubmitter{}
	buffer := captureBuffer{shards: []captureBuffer{{out: capture}}}
	for index := range 2 {
		buffer.point([]byte("perf.capture"), 1, int64(index))
		if err := buffer.flush(); err != nil {
			t.Fatal(err)
		}
	}
	if capture.calls != 2 || capture.acks[0] == nil || capture.acks[0] != capture.acks[1] {
		t.Fatal("two flushes did not share the same acknowledgement channel")
	}
}

// spec: A framed TCP message declaring more than 64 MiB is rejected before the receiver reads its body.
func TestPerfFramedMessageBound(t *testing.T) {
	const budget = 64 << 20
	options := NewFramingOptions()
	if options.MaxMessageSize == 0 || options.MaxMessageSize > budget {
		t.Fatalf("framed TCP admits %d bytes, want a positive limit within 64 MiB", options.MaxMessageSize)
	}
	calls := 0
	receiver := &TCP{logger: zap.NewNop(), maxMessageSize: options.MaxMessageSize,
		frameParser: func([]byte) ([]*points.Points, error) { calls++; return nil, nil }}
	receiver.Start()
	defer receiver.Stop()
	for _, size := range []uint32{1, budget + 1} {
		connection := &benchmarkReadConn{}
		connection.Reader.Reset(append(binary.BigEndian.AppendUint32(nil, size), 'x'))
		receiver.handleFraming(connection)
		if size > budget && connection.Reader.Len() != 1 {
			t.Fatal("oversized message body was read")
		}
	}
	if calls != 1 {
		t.Fatalf("parsed %d messages, want only the small one", calls)
	}
}

// spec: TCP stream intake budgets at most 8 MiB of payload and 64 MiB of dictionary per connection, and stops admitting dictionaries at 3 GiB in aggregate.
func TestPerfStreamReceiverLimits(t *testing.T) {
	options := NewOptions()
	receiver := &TCP{}
	if err := receiver.configureStream(options); err != nil {
		t.Fatal(err)
	}
	frame, dictionary := receiver.streamOptions.MaxFrameSize, receiver.streamOptions.DictionaryBytes
	if frame == 0 {
		frame = codec.DefaultMaxFrameSize
	}
	if dictionary == 0 {
		dictionary = codec.DefaultDictionaryBytes
	}
	total := receiver.streamDictionaryBudget
	if frame <= 0 || frame > 8<<20 || dictionary <= 0 || dictionary > 64<<20 || total > 3<<30 {
		t.Fatalf("stream byte budgets: frame=%d dictionary=%d aggregate=%d", frame, dictionary, total)
	}
	wire := streamWire(t, 0)
	for _, free := range []int64{int64(dictionary), int64(dictionary) - 1} {
		points, stats, _ := runStream(t, wire, func(receiver *TCP) {
			if err := receiver.configureStream(options); err != nil {
				t.Fatal(err)
			}
			receiver.streamDictionaryReserved.Store(total - free)
		})
		if admitted := free >= int64(dictionary); (len(points) > 0) != admitted || (stats["streamDecodeErrors"] == 0) != admitted {
			t.Fatalf("stream budget with %d bytes free for a %d-byte reservation: %d point batches, %v stats", free, dictionary, len(points), stats)
		}
	}
}

// spec: A 130-row stream run for 1 name reaches the cache in 3 calls with at most 64 points per call.
func TestPerfStreamRunBatchesCacheCalls(t *testing.T) {
	encoder, err := codec.NewEncoder(codec.Options{MaxRows: 130})
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	wire, err := codec.AppendPreamble(nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	for index := range 130 {
		if err := encoder.Add([]byte("perf.stream"), 1, int64(index)); err != nil {
			t.Fatal(err)
		}
	}
	wire, err = encoder.Flush(wire)
	if err != nil {
		t.Fatal(err)
	}
	var calls, total int
	receiver := &TCP{logger: zap.NewNop(), decompressor: newDecompressor("")}
	receiver.Start()
	defer receiver.Stop()
	receiver.SetStreamPointOut(func([]byte, float64, int64, *any) { calls++; total++ })
	receiver.SetStreamPointsOut(func(_ []byte, data []points.Point, _ *any) {
		calls++
		total += len(data)
		if len(data) > 64 {
			t.Errorf("cache callback got %d points, want at most 64", len(data))
		}
	})
	connection := &benchmarkReadConn{}
	connection.Reader.Reset(wire)
	receiver.HandleConnection(connection)
	if calls != 3 || total != 130 {
		t.Fatalf("cache received %d points in %d calls, want 130 in 3", total, calls)
	}
}
