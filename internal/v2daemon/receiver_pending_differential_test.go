package v2daemon

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"math"
	"net"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/partsformat"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2read"
	"github.com/go-graphite/go-carbon/internal/v2recv"
	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-carbon/receiver/stream/codec"
)

// Fix clocks so the direct and socket batching schedules use the same
// correction windows. A nonzero sealAfter seals the initial prefix.
type fixedReceiverClock struct {
	*applicationOwner
	sealAfter uint64
}

func (o fixedReceiverClock) Append(n []string, h []uint64, p []points.Point, seq []uint64, _ int64) error {
	before := o.p.cursor
	if err := o.applicationOwner.Append(n, h, p, seq, 1010); err != nil {
		return err
	}
	return o.seal(before)
}

func (o fixedReceiverClock) AppendBytes(text []byte, ends []int, h []uint64, p []points.Point, seq []uint64, _ int64) error {
	before := o.p.cursor
	if err := o.applicationOwner.AppendBytes(text, ends, h, p, seq, 1010); err != nil {
		return err
	}
	return o.seal(before)
}

func (o fixedReceiverClock) seal(before uint64) error {
	if o.sealAfter == 0 || before >= o.sealAfter || o.p.cursor < o.sealAfter {
		return nil
	}
	if err := o.p.Drain(); err != nil {
		return err
	}
	return o.p.engine.AppendBatches(o.p.index, nil, o.p.cursor, true)
}

// Wait drains accepted connections through EOF, including points left below
// the worker batch threshold. Wait for the listener to take the connections
// first so closing the listener cannot discard them from the TCP backlog.
func drainTestReceiver(t *testing.T, srv *v2recv.Server, connections uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for srv.Stats().Connections < connections {
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("receiver accepted %d of %d connections: %v", srv.Stats().Connections, connections, ctx.Err())
		}
	}
	if err := srv.Wait(ctx); err != nil {
		t.Fatal("receiver stopped:", err)
	}
}

// Stop workers before their store closes, including when a test fails early.
func stopTestReceiver(srv *v2recv.Server) {
	select {
	case <-srv.Done():
	default:
		srv.Abort(errors.New("test ended before receiver drained"))
		_ = srv.Wait(context.Background())
	}
}

func TestReceiverStoredRecordsAndReadsDifferential(t *testing.T) {
	t.Parallel()
	type image struct {
		Records map[string][]sealrollup.Record
		Reads   map[string][]uint64
	}
	// The stores are independent, but all modes consume the same input bits.
	const count, producers = 210, 2
	names := [...]string{"receiver.differential.0", "receiver.differential.1"}
	bits := [...]uint64{0, 1 << 63, 1, 0x7ff8000000000042, 0x7ff0000000000000, 0xfff0000000000000}
	var input [count]struct {
		name  string
		point points.Point
	}
	var sealAfter [producers]uint64
	for i := range input {
		input[i].name = names[(i/5)%len(names)]
		input[i].point = points.Point{Timestamp: 999 + int64(i%9), Value: math.Float64frombits(bits[i%len(bits)])}
		// The first 90 rows cover all nine timestamps for each name.
		if i < 90 {
			sealAfter[v2recv.OwnerFor(input[i].name, producers)]++
		}
	}

	root := t.TempDir()
	var images []image
	for _, mode := range []string{"direct", "binary", "bytes"} {
		func() {
			r, err := v2read.New(2, 16<<20, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			r.Identities = &v2core.PolicyCatalog{}
			s, err := Open(filepath.Join(root, mode), Config{Layer: 3, Producers: producers, Shards: 2, MaxCoreRows: 4096, GroupInterval: time.Hour, SealInterval: time.Hour, PublishInterval: time.Hour, Hooks: v2core.Hooks{Identities: r.Identities, PublishPending: r.PublishPending}})
			if err != nil {
				r.Close()
				t.Fatal(err)
			}
			defer s.Close()
			defer r.Close()
			resolve := func(name string) ([]byte, error) {
				return v2core.EncodeRollupPolicy(v2core.RollupPolicy{Name: partsformat.ID(name), Group: "test", Config: sealrollup.Config{Method: sealrollup.Sum, Archives: []sealrollup.Archive{{Step: 1, Count: 120}, {Step: 10, Count: 120}}}})
			}
			owners := make([]v2recv.Owner, producers)
			for i, p := range s.Producers {
				// Seal an initial prefix so later updates still exercise
				// corrections to an existing part.
				owners[i] = fixedReceiverClock{applicationOwner: &applicationOwner{p: p, resolve: resolve}, sealAfter: sealAfter[i]}
			}
			if mode == "binary" {
				l, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				defer l.Close()
				srv, err := v2recv.Start(l, owners, v2recv.Config{BatchSize: 7, SyncInterval: time.Hour})
				if err != nil {
					t.Fatal(err)
				}
				defer stopTestReceiver(srv)
				c, err := net.DialTimeout("tcp", l.Addr().String(), 5*time.Second)
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				if err := c.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
					t.Fatal(err)
				}
				encoder, err := codec.NewEncoder(codec.Options{MaxRows: 19, MaxNames: 16})
				if err != nil {
					t.Fatal(err)
				}
				defer encoder.Close()
				wire, _ := codec.AppendPreamble(nil, 0)
				for _, item := range input {
					if err = encoder.Add([]byte(item.name), item.point.Value, item.point.Timestamp); err != nil {
						t.Fatal(err)
					}
					if encoder.Ready() {
						wire, err = encoder.Flush(wire)
						if err != nil {
							t.Fatal(err)
						}
					}
				}
				wire, err = encoder.Flush(wire)
				if err != nil {
					t.Fatal(err)
				}
				for len(wire) > 0 {
					n := min(137, len(wire))
					if _, err = c.Write(wire[:n]); err != nil {
						t.Fatal(err)
					}
					wire = wire[n:]
				}
				if err = c.Close(); err != nil {
					t.Fatal(err)
				}
				drainTestReceiver(t, srv, 1)
				if got := srv.Stats(); got.Accepted != count || got.Rejected+got.ParseErrors+got.SinkErrors+got.TransportErrors != 0 {
					t.Fatal(got)
				}
			} else {
				for _, item := range input {
					owner := owners[v2recv.OwnerFor(item.name, producers)]
					data := []points.Point{item.point}
					if mode == "bytes" {
						err = owner.(v2recv.ByteOwner).AppendBytes([]byte(item.name), []int{len(item.name)}, nil, data, nil, 1010)
					} else {
						err = owner.Append([]string{item.name}, nil, data, nil, 1010)
					}
					if err != nil {
						t.Fatal(err)
					}
				}
				for _, o := range owners {
					if err = o.Drain(); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err = sealDrainedProducers(s); err != nil {
				t.Fatal(err)
			}
			im := image{Records: map[string][]sealrollup.Record{}, Reads: map[string][]uint64{}}
			for _, db := range s.Core.DBs() {
				snap := db.NewSnapshot()
				err = v2core.ScanRollups(snap, func(p v2core.RollupPolicy, _ v2core.RollupMetadata, records []sealrollup.Record) error {
					im.Records[string(p.Name)] = append(im.Records[string(p.Name)], records...)
					return nil
				})
				snap.Close()
				if err != nil {
					t.Fatal(err)
				}
			}
			for name, records := range im.Records {
				if !slices.ContainsFunc(records, func(r sealrollup.Record) bool { return r.Correction }) {
					t.Fatalf("%s: no correction records for %s", mode, name)
				}
				sort.Slice(records, func(i, j int) bool {
					if records[i].Archive != records[j].Archive {
						return records[i].Archive < records[j].Archive
					}
					return records[i].Slot < records[j].Slot
				})
				err = r.FetchMany(context.Background(), []string{name}, 990, 1010, 1010, func(_ string, series *v2read.Series) error {
					for _, v := range series.Values {
						im.Reads[name] = append(im.Reads[name], math.Float64bits(v))
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			if len(im.Records) != 2 {
				t.Fatal("missing names", len(im.Records))
			}
			b, err := json.Marshal(im)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("mode=%s stored-records-reads-sha256=%x", mode, sha256.Sum256(b))
			images = append(images, im)
		}()
	}
	for i := 1; i < len(images); i++ {
		if !reflect.DeepEqual(images[0], images[i]) {
			t.Fatalf("input mode %d changed stored records or read bits", i)
		}
	}
}
