package v2core

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"

	partsformat "github.com/go-graphite/go-carbon/internal/v2part"
)

// L0 run files hold an owner's published head between seals (Config.L0).
// Each publication writes the applications it adds as one file, through a
// temporary name and a rename, before readers can see them, so a render never
// shows a point a kill -9 would lose. The seal that covers a file unlinks it
// once the part and frontier are durable. Restart loads every file present:
// each row keeps its application Order and Clock, so loading rows a seal
// already covers converges to the same records. Files are written, never
// fsynced: a kill -9 keeps them in the page cache, a power loss may lose them.
// So Config.L0Dir may put them on tmpfs, which keeps the same guarantee
// without process or device writes.
//
// Version 4 predicts order, clock and sample time from the preceding
// applications of the run. Versions 1 (catalog NumericIDs) and 3 (packed
// dictionary IDs) remain readable through the same replay path.
const (
	l0Magic   = "V2L0\x04"
	l0MagicV3 = "V2L0\x03"
	l0MagicV1 = "V2L0\x01"
)

// The low five tag bits hold an order delta of 1–31. Zero signals a
// separate signed varint. Clock and time updates are signed varints too.
// Without l0Full the application has no policy and consists of one row
// with its application's ID and order. The full body uses the v3 layout
// following the application header and leaves the time predictor alone.
const (
	l0OrderMask = 1<<5 - 1
	l0Clock     = 1 << 5
	l0Time      = 1 << 6
	l0Full      = 1 << 7
)

// l0WireID reorders an engine ID so its uvarint is short: a NumericID is
// id<<1; a packed ID sets bit 0, puts the vshard in bits 1-12, then a group
// below 8 in 3 bits (bit 13 clear) or any group in 15 bits (bit 13 set),
// and its dense dictionary ID last, so the high bits stay zero.
func l0WireID(id uint64) uint64 {
	if !IsPackedID(id) {
		return id << 1
	}
	g, v, d := UnpackID(id)
	if g < 8 {
		return 1 | uint64(v)<<1 | uint64(g)<<14 | uint64(d)<<17
	}
	return 1 | uint64(v)<<1 | 1<<13 | uint64(g)<<14 | uint64(d)<<29
}

// l0ID inverts l0WireID; ok is false for a value it never writes.
func l0ID(w uint64) (uint64, bool) {
	if w&1 == 0 {
		return w >> 1, true
	}
	v := uint16(w>>1) & (partsformat.VirtualShards - 1)
	if w>>13&1 == 0 {
		return PackID(uint16(w>>14)&7, v, uint32(w>>17)), w < 1<<49
	}
	return PackID(uint16(w>>14)&(maxPackedGroups-1), v, uint32(w>>29)), w < 1<<61
}

var l0Table = crc32.MakeTable(crc32.Castagnoli)

// encodeL0 writes the magic, a fixed-width application count, the applications
// and a CRC-32C. Row segments encode straight from their packed arrays:
// no row objects and no catalog lookups (LoadL0 resolves handles).
func encodeL0(dst []byte, v PendingView) []byte {
	dst = append(dst[:0], l0Magic...)
	e := l0Encoder{dst: binary.LittleEndian.AppendUint64(dst, 0)}
	for si := range v.segs {
		s := &v.segs[si]
		if s.cold != nil {
			for i := range s.cold {
				e.batch(&s.cold[i])
			}
			continue
		}
		s.appendL0(&e, v.durable)
	}
	binary.LittleEndian.PutUint64(e.dst[len(l0Magic):], e.count)
	return binary.LittleEndian.AppendUint32(e.dst, crc32.Checksum(e.dst, l0Table))
}

type l0Encoder struct {
	dst         []byte
	count       uint64
	order       uint64
	clock, time int64
}

func (e *l0Encoder) header(id, order uint64, clock, t int64, full bool) {
	dOrder := order - e.order
	dClock := clock - e.clock
	var tag byte
	if dOrder <= l0OrderMask {
		tag = byte(dOrder)
	}
	if dClock != 0 {
		tag |= l0Clock
	}
	if full {
		tag |= l0Full
	} else if t != e.time {
		tag |= l0Time
	}
	dst := binary.AppendUvarint(append(e.dst, tag), l0WireID(id))
	if tag&l0OrderMask == 0 {
		dst = binary.AppendVarint(dst, int64(dOrder))
	}
	if tag&l0Clock != 0 {
		dst = binary.AppendVarint(dst, dClock)
	}
	if tag&l0Time != 0 {
		dst = binary.AppendVarint(dst, t-e.time)
		e.time = t
	}
	e.dst, e.order, e.clock = dst, order, clock
	e.count++
}

func (e *l0Encoder) batch(b *coreBatch) {
	if len(b.Policy) == 0 && len(b.Points) == 1 {
		p := b.Points[0]
		if p.ID == b.ID && p.Seq == b.Order {
			e.header(b.ID, b.Order, b.Clock, p.Time, false)
			e.dst = binary.LittleEndian.AppendUint64(e.dst, p.Bits)
			return
		}
	}
	e.header(b.ID, b.Order, b.Clock, 0, true)
	e.dst = binary.AppendUvarint(e.dst, uint64(len(b.Policy)))
	e.dst = append(e.dst, b.Policy...)
	e.dst = binary.AppendUvarint(e.dst, uint64(len(b.Points)))
	for _, p := range b.Points {
		e.row(b.ID, b.Order, p)
	}
}

func (e *l0Encoder) row(app, order uint64, p row) {
	dst := binary.AppendVarint(e.dst, int64(p.ID-app))
	dst = binary.AppendVarint(dst, p.Time)
	dst = binary.LittleEndian.AppendUint64(dst, p.Bits)
	e.dst = binary.AppendVarint(dst, int64(p.Seq-order))
}

// appendL0 encodes directly from a packed row segment. Rows ascend, so one
// cursor walks the escapes. Head slots are written as durable IDs.
func (s *pendingSegment) appendL0(e *l0Encoder, durableOf func(uint64) uint64) {
	first := s.firstRow()
	escape := sort.Search(len(s.escapes), func(i int) bool { return s.escapes[i].Row >= first })
	var lastRaw, lastID uint64
	have := false
	durable := func(raw uint64) uint64 {
		if !have || raw != lastRaw {
			lastRaw, lastID, have = raw, durableOf(raw), true
		}
		return lastID
	}
	idTime := func(pk *pendingPacket, k uint32) (uint64, int64) {
		if escape < len(s.escapes) && s.escapes[escape].Row == k {
			e := &s.escapes[escape]
			escape++
			return durable(e.ID), e.Time
		}
		r := &s.rows[k]
		return durable(uint64(r.ID)), pk.Base + int64(r.DT)
	}
	for pi := range s.packets {
		pk := &s.packets[pi]
		end := pk.FirstRow + pk.Rows
		for lo := pk.FirstRow; lo < end; {
			d := s.delta(pk, lo)
			hi := lo + 1
			for hi < end && s.delta(pk, hi) == d {
				hi++
			}
			order := pk.FirstOrder + uint64(d)
			app, t := idTime(pk, lo)
			seq := func(k uint32) uint64 {
				if pk.Flags&pendingSeq != 0 {
					return s.seqs[pk.Seqs+k-pk.FirstRow]
				}
				return order
			}
			if hi-lo == 1 && seq(lo) == order {
				e.header(app, order, pk.Clock, t, false)
				e.dst = binary.LittleEndian.AppendUint64(e.dst, s.rows[lo].Bits)
			} else {
				e.header(app, order, pk.Clock, 0, true)
				e.dst = binary.AppendUvarint(e.dst, 0) // no policy bytes
				e.dst = binary.AppendUvarint(e.dst, uint64(hi-lo))
				for k, id := lo, app; k < hi; k++ {
					if k > lo {
						id, t = idTime(pk, k)
					}
					e.row(app, order, row{ID: id, Time: t, Bits: s.rows[k].Bits, Seq: seq(k)})
				}
			}
			lo = hi
		}
	}
}

var errL0Corrupt = errors.New("corrupt L0 run file")

// decodeL0 returns the applications of one file image. Handles are left nil;
// the owner resolves them through its catalog when it loads the rows.
func decodeL0(b []byte) ([]coreBatch, error) {
	if len(b) < len(l0Magic)+4 {
		return nil, errL0Corrupt
	}
	version := string(b[:len(l0Magic)])
	switch version {
	case l0Magic, l0MagicV3, l0MagicV1:
	default:
		return nil, errL0Corrupt
	}
	body := b[:len(b)-4]
	if crc32.Checksum(body, l0Table) != binary.LittleEndian.Uint32(b[len(b)-4:]) {
		return nil, errL0Corrupt
	}
	r := body[len(l0Magic):]
	bad := false
	uv := func() uint64 {
		v, n := binary.Uvarint(r)
		if n <= 0 {
			bad = true
			return 0
		}
		r = r[n:]
		return v
	}
	sv := func() int64 {
		v, n := binary.Varint(r)
		if n <= 0 {
			bad = true
			return 0
		}
		r = r[n:]
		return v
	}
	var count uint64
	if version == l0Magic {
		if len(r) < 8 {
			return nil, errL0Corrupt
		}
		count, r = binary.LittleEndian.Uint64(r), r[8:]
	} else {
		count = uv()
	}
	// The shortest application is a full v4 header, ID and two zero
	// lengths. Bound the allocation by bytes present in the file.
	if bad || count > uint64(len(r)/4) {
		return nil, errL0Corrupt
	}
	out := make([]coreBatch, count)
	var order uint64
	var clock, t int64
	for i := range out {
		b := &out[i]
		full := true
		if version == l0Magic {
			if len(r) == 0 {
				return nil, errL0Corrupt
			}
			tag := r[0]
			r = r[1:]
			b.ID = uv()
			delta := uint64(tag & l0OrderMask)
			if delta == 0 {
				delta = uint64(sv())
			}
			order += delta
			if tag&l0Clock != 0 {
				clock += sv()
			}
			full = tag&l0Full != 0
			if tag&l0Time != 0 {
				if full {
					return nil, errL0Corrupt
				}
				t += sv()
			}
			b.Order, b.Clock = order, clock
		} else {
			b.ID, b.Order, b.Clock = uv(), uv(), sv()
		}
		if version != l0MagicV1 {
			var ok bool
			if b.ID, ok = l0ID(b.ID); !ok {
				bad = true
			}
		}
		if !full {
			if bad || len(r) < 8 {
				return nil, errL0Corrupt
			}
			b.Points = []row{{ID: b.ID, Time: t, Bits: binary.LittleEndian.Uint64(r), Seq: b.Order}}
			r = r[8:]
			continue
		}
		if n := uv(); !bad && n > 0 {
			if n > uint64(len(r)) {
				return nil, errL0Corrupt
			}
			b.Policy, r = slices.Clone(r[:n]), r[n:]
		}
		n := uv()
		if bad || n > uint64(len(r)/11) {
			return nil, errL0Corrupt
		}
		b.Points = make([]row, n)
		for j := range b.Points {
			p := &b.Points[j]
			p.ID = b.ID + uint64(sv())
			p.Time = sv()
			if bad || len(r) < 8 {
				return nil, errL0Corrupt
			}
			p.Bits, r = binary.LittleEndian.Uint64(r), r[8:]
			p.Seq = b.Order + uint64(sv())
		}
		if bad {
			return nil, errL0Corrupt
		}
	}
	if len(r) != 0 {
		return nil, errL0Corrupt
	}
	return out, nil
}

func (o *coreOwner) l0Dir() string {
	if o.cfg.L0Dir != "" {
		return filepath.Join(o.cfg.L0Dir, fmt.Sprintf("owner-%03d", o.index))
	}
	return filepath.Join(o.dir, "l0")
}

// openL0 creates the owner's L0 directory, removes temporaries a kill left
// before their rename and returns the files present, oldest first, and the
// next file number.
func (o *coreOwner) openL0() ([]string, uint64, error) {
	dir := o.l0Dir()
	if err := os.MkdirAll(dir, 0750); err != nil {
		return nil, 0, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, 0, err
	}
	var files []string
	next := uint64(1)
	for _, e := range entries {
		name := e.Name()
		if strings.HasSuffix(name, ".tmp") {
			if err := os.Remove(filepath.Join(dir, name)); err != nil {
				return nil, 0, err
			}
			continue
		}
		seq, err := l0FileSequence(name)
		if err != nil {
			return nil, 0, err
		}
		files = append(files, filepath.Join(dir, name))
		next = max(next, seq+1)
	}
	// Zero-padded names sort by number.
	slices.Sort(files)
	return files, next, nil
}

func l0FileSequence(path string) (uint64, error) {
	name := filepath.Base(path)
	seq, err := strconv.ParseUint(strings.TrimPrefix(name, "l0-"), 10, 64)
	if err != nil || seq == 0 || !strings.HasPrefix(name, "l0-") {
		return 0, fmt.Errorf("unexpected L0 file %s", name)
	}
	return seq, nil
}

// retireCoveredL0 takes sequence-ordered paths and unlinks only the prefix
// named by the synced owner frontier. A later seal may still need its L0.
func retireCoveredL0(files []string, through uint64) error {
	for i, path := range files {
		seq, err := l0FileSequence(path)
		if err != nil {
			return err
		}
		if seq > through {
			return unlinkL0(files[:i])
		}
	}
	return unlinkL0(files)
}

// writeL0 publishes one run file through a temporary name and a rename.
func (o *coreOwner) writeL0(v PendingView) (string, error) {
	o.l0Buf = encodeL0(o.l0Buf, v)
	path := filepath.Join(o.l0Dir(), fmt.Sprintf("l0-%020d", o.l0Next))
	o.l0Next++
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, o.l0Buf, 0600); err != nil {
		return "", err
	}
	if o.stage != nil {
		o.stage("l0-written")
	}
	if err := os.Rename(tmp, path); err != nil {
		return "", err
	}
	if o.stage != nil {
		o.stage("l0-renamed")
	}
	o.l0Bytes.Add(uint64(len(o.l0Buf)))
	return path, nil
}

// unlinkL0 removes run files a durable seal covers.
func unlinkL0(files []string) error {
	for _, f := range files {
		if err := os.Remove(f); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

// readL0 decodes run files in order into one application sequence.
func readL0(files []string) ([]coreBatch, error) {
	var batches []coreBatch
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return nil, err
		}
		decoded, err := decodeL0(b)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", f, err)
		}
		batches = append(batches, decoded...)
	}
	return batches, nil
}

// LoadL0 reads every L0 run file present into its owner's head, as published
// rows the next seal covers and whose files it then unlinks. Call it once,
// before intake. The callback may open the catalog resolving each kept
// application; an error leaves this owner's files untouched. keep sees each
// loaded application with its owner: callers continue
// each producer's order above them and drop the ones a durable seal already
// covers (a kill between a seal's commit and its unlink), which the rollup
// reducer would refuse as not after its frontier.
func (e *coreEngine) LoadL0(keep func(owner int, b *Batch) (bool, error)) error {
	if !e.cfg.L0 {
		return nil
	}
	for owner, o := range e.owners {
		files := o.l0Files
		o.l0Files = nil
		if len(files) == 0 {
			continue
		}
		through := o.frontier.Load().L0Through
		if through != 0 {
			if err := retireCoveredL0(files, through); err != nil {
				return err
			}
			for len(files) != 0 {
				seq, err := l0FileSequence(files[0])
				if err != nil {
					return err
				}
				if seq > through {
					break
				}
				files = files[1:]
			}
			if len(files) == 0 {
				continue
			}
		}
		batches, err := readL0(files)
		if err != nil {
			return err
		}
		if keep != nil {
			kept := batches[:0]
			for i := range batches {
				ok, err := keep(owner, &batches[i])
				if err != nil {
					return err
				}
				if ok {
					kept = append(kept, batches[i])
				}
			}
			batches = kept
		}
		// Like producer packets, rows carry every point and batches share them.
		n := 0
		for i := range batches {
			n += len(batches[i].Points)
		}
		rows := make([]row, 0, n)
		for i := range batches {
			b := &batches[i]
			b.Registered = o.lookup(b.ID)
			if b.Registered == nil && IsPackedID(b.ID) && len(b.Policy) == 0 {
				// A name the dictionary alone knows (no catalog bound it).
				if b.Registered, err = e.identities.dictIdentity(b.ID); err != nil {
					return fmt.Errorf("%s: L0 application %#x: %w", files[0], b.ID, err)
				}
			}
			if e.cfg.Rollups && b.Registered == nil && len(b.Policy) == 0 {
				return fmt.Errorf("%s: L0 application %d has no catalog entry", files[0], b.ID)
			}
			start := len(rows)
			rows = append(rows, b.Points...)
			b.Points = rows[start:len(rows):len(rows)]
		}
		ack := make(chan error, 1)
		if err := o.queues[0].push(&corePacket{rows: rows, batches: batches, l0: files, ack: ack}, o.dead); err != nil {
			return err
		}
		select {
		case err := <-ack:
			if err != nil {
				return err
			}
		case <-o.dead:
			return errors.New("owner stopped while loading L0")
		}
	}
	return nil
}
