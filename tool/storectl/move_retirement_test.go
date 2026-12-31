package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2daemon"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/internal/v2read"
	"github.com/go-graphite/go-carbon/points"
)

func resizeFill(t *testing.T, s *v2daemon.Store, names []string, stamp, clock int64, epoch int) {
	t.Helper()
	p := s.Producers[0]
	cfg := sealrollup.Config{Method: sealrollup.Sum, XFilesFactor: .5,
		Archives: []sealrollup.Archive{{Step: 10, Count: 120}, {Step: 60, Count: 4320}}}
	var samples [32][3]points.Point
	apps := make([]v2daemon.Application, len(samples))
	seq := []uint64{1, 2, 3}
	for start := 0; start < len(names); start += len(apps) {
		batch := names[start:min(start+len(apps), len(names))]
		for j, name := range batch {
			policy, err := v2core.EncodeRollupPolicy(v2core.RollupPolicy{Name: v2part.ID(name), Group: "resize", Config: cfg})
			if err != nil {
				t.Fatal(err)
			}
			for k := range samples[j] {
				value := uint64(start+j+1)*0x9e3779b97f4a7c15 + uint64(epoch*17+k)*0xbf58476d1ce4e5b9
				samples[j][k] = points.Point{Timestamp: stamp + int64(k)*10, Value: float64(value>>12) / 1024}
			}
			apps[j] = v2daemon.Application{Name: name, Policy: policy, Order: uint64(epoch*64 + start + j + 1), Clock: clock, Points: samples[j][:], Sequence: seq}
		}
		if err := p.AppendApplications(apps[:len(batch)]); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Flush(); err != nil {
		t.Fatal(err)
	}
	t.Logf("stage=seal when=%s epoch=%d names=%d samples=%d", time.Now().Format(time.RFC3339), epoch, len(names), 3*len(names))
}

func resizeDigest(ctx context.Context, r *v2read.Reader, names []string, from, until, now, step int64) ([32]byte, int, error) {
	h := sha256.New()
	var slots, seen int
	var field [8]byte
	add := func(x uint64) {
		binary.LittleEndian.PutUint64(field[:], x)
		_, _ = h.Write(field[:])
	}
	for start := 0; start < len(names); start += 4096 {
		batch := names[start:min(start+4096, len(names))]
		err := r.FetchMany(ctx, batch, from, until, now, func(name string, s *v2read.Series) error {
			if seen >= len(names) || name != names[seen] {
				return fmt.Errorf("unexpected render name=%s at index=%d", name, seen)
			}
			seen++
			add(uint64(len(name)))
			_, _ = h.Write([]byte(name))
			if s == nil {
				return fmt.Errorf("nil render for %s at step %d", name, step)
			}
			if s.Step != step || len(s.Values) != len(s.Occupied) {
				return fmt.Errorf("unexpected render name=%s step=%d wanted_step=%d", name, s.Step, step)
			}
			add(1)
			add(uint64(s.From))
			add(uint64(s.Until))
			add(uint64(s.Step))
			add(uint64(len(s.Values)))
			populated := false
			for i, value := range s.Values {
				if s.Occupied[i] {
					slots++
					populated = populated || !math.IsNaN(value)
					add(1)
				} else {
					add(0)
				}
				add(math.Float64bits(value))
			}
			if !populated {
				return fmt.Errorf("empty render for %s at step %d", name, step)
			}
			return nil
		})
		if err != nil {
			return [32]byte{}, slots, err
		}
	}
	if seen != len(names) {
		return [32]byte{}, slots, fmt.Errorf("rendered %d names, want %d", seen, len(names))
	}
	var digest [32]byte
	copy(digest[:], h.Sum(nil))
	return digest, slots, nil
}

func resizeNames(t *testing.T, r *v2read.Reader, want []string) {
	t.Helper()
	names, err := r.Names(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(names)
	if !slices.Equal(names, want) {
		t.Fatalf("catalog: %d names, want exact set of %d", len(names), len(want))
	}
}

type retirementStore struct {
	*v2daemon.Store
	reader *v2read.Reader
	root   string
}

func openRetirementStore(t *testing.T, root string, now int64, hooks v2core.Hooks) *retirementStore {
	t.Helper()
	r, err := v2read.New(1, 16<<20, 2<<20)
	if err != nil {
		t.Fatal(err)
	}
	r.Now = func() time.Time { return time.Unix(now, 0) }
	r.Identities = &v2core.PolicyCatalog{}
	hooks.Identities, hooks.PublishPending, hooks.Now = r.Identities, r.PublishPending, r.Now
	s, err := v2daemon.Open(root, v2daemon.Config{
		Layer: 3, Producers: 1, Shards: 1, MaxPendingRows: 256,
		GroupInterval: time.Hour, SealInterval: time.Hour, Hooks: hooks,
	})
	if err != nil {
		r.Close()
		t.Fatal(err)
	}
	out := &retirementStore{Store: s, reader: r, root: root}
	t.Cleanup(func() { out.close(t) })
	return out
}

func (s *retirementStore) close(t *testing.T) {
	t.Helper()
	if s.Store != nil {
		s.reader.Close()
		if err := s.Store.Close(); err != nil {
			t.Error(err)
		}
		s.Store = nil
	}
}

func (s *retirementStore) parts(t *testing.T) []v2core.SnapshotPart {
	t.Helper()
	pin := s.Core.DBs()[0].NewSnapshot()
	defer pin.Close()
	dir := filepath.Join(s.root, "placement-group-00000001", "core", "owner-000")
	parts, err := (v2core.SealedSnapshotReader{Snapshot: pin, Directory: dir}).ReadPartFiles(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return parts
}

func retirementDescriptor(t *testing.T, path string) v2part.Descriptor {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	d, err := v2part.ParseDescriptor(b)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

type retirementRender struct {
	Digest [32]byte
	Slots  int
}

type retirementFixture struct {
	donor, target           *retirementStore
	now                     int64
	manifest                v2core.PartSnapshot
	source                  v2part.PartID
	export                  *httptest.Server
	all, moved, retained    []string
	movedWant, retainedWant [2]retirementRender
}

func openRetirementFixture(t *testing.T, stage func(string), indexed bool) *retirementFixture {
	t.Helper()
	t.Setenv("CORE_MERGE_WORKERS", "0")
	f := &retirementFixture{now: time.Date(2027, 1, 1, 0, 10, 0, 0, time.UTC).Unix()}
	old, recent := f.now-1140, f.now-120
	root := t.TempDir()
	f.donor = openRetirementStore(t, filepath.Join(root, "donor"), f.now, v2core.Hooks{Stage: stage})
	f.target = openRetirementStore(t, filepath.Join(root, "target"), f.now, v2core.Hooks{})
	for i := range 32 {
		name := fmt.Sprintf("resize.requests.%02d", i)
		f.all = append(f.all, name)
		if v2part.Route(v2part.ID(name))%2 == 0 {
			f.moved = append(f.moved, name)
		} else {
			f.retained = append(f.retained, name)
		}
	}
	resizeFill(t, f.donor.Store, f.moved, old, old+30, 0)
	resizeFill(t, f.donor.Store, f.moved, old+60, old+90, 1)
	resizeFill(t, f.donor.Store, f.retained, old, old+90, 2)
	resizeFill(t, f.donor.Store, f.retained, old+60, old+90, 3)
	resizeFill(t, f.donor.Store, f.moved, recent, f.now, 4)
	resizeFill(t, f.donor.Store, f.retained, recent, f.now, 5)
	resizeNames(t, f.donor.reader, f.all)
	f.movedWant = f.digests(t, f.donor.reader, f.moved)
	f.retainedWant = f.digests(t, f.donor.reader, f.retained)

	var inventory partManifestReader
	parts := f.donor.parts(t)
	for _, p := range parts {
		if !strings.HasSuffix(p.Path, ".sst") {
			continue
		}
		d := retirementDescriptor(t, p.Path+".descriptor")
		moved := 0
		for _, shard := range d.VShards {
			if shard%2 == 0 {
				moved++
			}
		}
		if moved == 0 {
			continue
		}
		if moved != len(d.VShards) {
			t.Fatal("fixture export cuts through a part")
		}
		index := slices.IndexFunc(parts, func(file v2core.SnapshotPart) bool { return file.Path == p.Path+".descriptor" })
		if index < 0 {
			t.Fatal("fixture export is missing a descriptor")
		}
		inventory.parts = append(inventory.parts, p, parts[index])
		f.source = d.Source.Incarnation
	}
	if len(inventory.parts) != 6 {
		t.Fatalf("fixture pinned %d files, want six", len(inventory.parts))
	}
	dir := filepath.Join(root, "snapshot")
	link := v2core.LinkPartSnapshot
	if indexed {
		link = v2core.LinkMoveSnapshot
	}
	m, err := link(t.Context(), dir, inventory)
	if err != nil {
		t.Fatal(err)
	}
	if indexed && retirementDescriptor(t, filepath.Join(dir, m.Parts[1].ID+".part")).NameIndex.Bytes == 0 {
		t.Fatal("move export did not include its discovery index")
	}
	m.Epoch = 7
	f.manifest = m
	f.export = httptest.NewServer(partSnapshotHandler(dir, m, ""))
	t.Cleanup(f.export.Close)
	return f
}

func (f *retirementFixture) digests(t *testing.T, r *v2read.Reader, names []string) [2]retirementRender {
	t.Helper()
	var result [2]retirementRender
	for i, w := range []struct{ from, until, step int64 }{
		{f.now - 130, f.now - 80, 10},
		{f.now - 1260, f.now - 960, 60},
	} {
		digest, slots, err := resizeDigest(t.Context(), r, names, w.from, w.until, f.now, w.step)
		if err != nil || slots == 0 {
			t.Fatalf("step=%d names=%d slots=%d: %v", w.step, len(names), slots, err)
		}
		result[i] = retirementRender{Digest: digest, Slots: slots}
	}
	return result
}

func (f *retirementFixture) assertView(t *testing.T, donorMoved bool) {
	t.Helper()
	donorNames := f.retained
	if donorMoved {
		donorNames = f.all
	}
	resizeNames(t, f.donor.reader, donorNames)
	resizeNames(t, f.target.reader, f.moved)
	if got := f.digests(t, f.target.reader, f.moved); got != f.movedWant {
		t.Fatalf("receiver moved digests %+v, want %+v", got, f.movedWant)
	}
	if donorMoved {
		if got := f.digests(t, f.donor.reader, f.moved); got != f.movedWant {
			t.Fatalf("donor moved digests %+v, want %+v", got, f.movedWant)
		}
	} else {
		for _, name := range f.moved {
			for _, w := range [][2]int64{{f.now - 130, f.now - 80}, {f.now - 1260, f.now - 960}} {
				err := f.donor.reader.FetchMany(t.Context(), []string{name}, w[0], w[1], f.now, func(string, *v2read.Series) error { return nil })
				if !errors.Is(err, v2read.ErrNotFound) {
					t.Fatalf("donor render for %q after removal: %v", name, err)
				}
			}
		}
	}
	if got := f.digests(t, f.donor.reader, f.retained); got != f.retainedWant {
		t.Fatalf("retained digests %+v, want %+v", got, f.retainedWant)
	}
	t.Logf("donor_names=%d target_names=%d moved_slots=%d/%d moved_digest=%x/%x retained_slots=%d/%d retained_digest=%x/%x",
		len(donorNames), len(f.moved), f.movedWant[0].Slots, f.movedWant[1].Slots, f.movedWant[0].Digest, f.movedWant[1].Digest,
		f.retainedWant[0].Slots, f.retainedWant[1].Slots, f.retainedWant[0].Digest, f.retainedWant[1].Digest)
}

func (f *retirementFixture) copy(t *testing.T, beforeAck bool) v2daemon.MoveStatus {
	t.Helper()
	return f.copyFrom(t, f.export.URL, "", false, beforeAck)
}

func (f *retirementFixture) copyFrom(t *testing.T, source, id string, mount, beforeAck bool) v2daemon.MoveStatus {
	t.Helper()
	calls := 0
	admin := v2daemon.NewMoveAdmin(f.target.root, f.target.Store, func(_ int, run func() error) error {
		err := run()
		calls++
		// The second owner call durably attaches the data. Interrupt the
		// handler before it can persist the final acknowledgement.
		if err == nil && beforeAck && calls == 2 {
			return errors.New("fixture stopped before acknowledgement")
		}
		return err
	})
	defer func() {
		if err := admin.Close(); err != nil {
			t.Error(err)
		}
	}()
	if mount {
		admin.EnableCoverageMount(func(run func() error) error { return run() }, nil)
	}
	server := httptest.NewServer(admin)
	defer server.Close()
	var out bytes.Buffer
	err := copyMoveWithToken(server.URL, source, id, "", f.now, mount, &out)
	if beforeAck {
		if err == nil || !strings.Contains(err.Error(), "fixture stopped before acknowledgement") {
			t.Fatalf("expected interruption before acknowledgement, got %v", err)
		}
	} else if err != nil {
		t.Fatalf("copy: %v (%s)", err, out.String())
	}
	var status v2daemon.MoveStatus
	dec := json.NewDecoder(&out)
	for {
		err := dec.Decode(&status)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	return status
}

func (f *retirementFixture) status(t *testing.T, id string) v2daemon.MoveStatus {
	t.Helper()
	admin := v2daemon.NewMoveAdmin(f.target.root, f.target.Store, func(_ int, run func() error) error { return run() })
	response := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/admin/v2/move/status?id="+id, nil)
	admin.ServeHTTP(response, request)
	var status v2daemon.MoveStatus
	if response.Code != http.StatusOK {
		t.Fatalf("status: %d %s", response.Code, response.Body)
	}
	if err := json.NewDecoder(response.Body).Decode(&status); err != nil {
		t.Fatal(err)
	}
	return status
}

func (f *retirementFixture) activation(t *testing.T, status v2daemon.MoveStatus) v2core.MoveActivation {
	t.Helper()
	var shards []uint16
	for _, name := range f.moved {
		shards = append(shards, v2part.Route(v2part.ID(name)))
	}
	slices.Sort(shards)
	shards = slices.Compact(shards)
	b, err := json.Marshal(f.manifest)
	if err != nil {
		t.Fatal(err)
	}
	a := status.Activation
	if !status.Done || a == nil || a.Source != f.source || a.Epoch != f.manifest.Epoch || a.Group != "resize" ||
		a.Manifest != sha256.Sum256(b) || !slices.Equal(a.VShards, shards) {
		t.Fatalf("wrong activation for installed coverage: %+v", a)
	}
	return *a
}

func (f *retirementFixture) replaceParts(t *testing.T) string {
	t.Helper()
	if n, err := f.donor.Core.ForceMerge(); err != nil || n == 0 {
		t.Fatalf("donor merge count=%d: %v", n, err)
	}
	var mixed string
	parts := f.donor.parts(t)
	for _, p := range parts {
		if strings.HasSuffix(p.Path, ".sst") && slices.ContainsFunc(f.manifest.Parts, func(old v2core.SnapshotPart) bool { return old.ID == p.ID }) {
			t.Fatalf("pinned part %s survived the merge", p.ID)
		}
		if strings.HasSuffix(p.Path, ".descriptor") {
			d := retirementDescriptor(t, p.Path)
			even := func(shard uint16) bool { return shard%2 == 0 }
			if slices.ContainsFunc(d.VShards, even) && slices.ContainsFunc(d.VShards, func(shard uint16) bool { return !even(shard) }) {
				mixed = strings.TrimSuffix(p.Path, ".descriptor")
			}
		}
	}
	if mixed == "" {
		t.Fatal("donor did not merge moved and retained coverage")
	}
	t.Log("maintenance replaced all three pinned data parts, with mixed coverage")
	return mixed
}

func (f *retirementFixture) reopen(t *testing.T, transfer string, recoverMove bool) v2daemon.MoveStatus {
	t.Helper()
	f.donor.close(t)
	f.target.close(t)
	f.target = openRetirementStore(t, f.target.root, f.now, v2core.Hooks{})
	status := f.status(t, transfer)
	var hooks v2core.Hooks
	if recoverMove {
		a := f.activation(t, status)
		hooks.RecoverMove = &a
	}
	f.donor = openRetirementStore(t, f.donor.root, f.now, hooks)
	return status
}

func TestMoveRetiresCoverageAfterDonorMerge(t *testing.T) {
	f := openRetirementFixture(t, nil, false)
	mixed := f.replaceParts(t)
	status := f.copy(t, false)
	a := f.activation(t, status)
	f.assertView(t, true)
	if err := f.donor.Core.RetireMove(a); err != nil {
		t.Fatal(err)
	}
	f.assertView(t, false)
	f.activation(t, f.reopen(t, status.ID, false))
	f.activation(t, f.copy(t, false))
	f.assertView(t, false)
	if _, err := os.Stat(mixed); err != nil {
		t.Fatalf("mixed part must remain available for retained coverage: %v", err)
	}
	if err := f.donor.Core.RetireMove(a); err != nil {
		t.Fatalf("retry: %v", err)
	}
	bad := a
	bad.Manifest[0] ^= 1
	if err := f.donor.Core.RetireMove(bad); err == nil {
		t.Fatal("retirement accepted different coverage under the same epoch")
	}
	f.assertView(t, false)
}

func TestMoveActivationCopyPaths(t *testing.T) {
	for _, tt := range []struct {
		name                   string
		legacy, mount, indexed bool
	}{
		{name: "journal"},
		{name: "legacy", legacy: true},
		{name: "journal_mount", mount: true},
		{name: "journal_mount_indexed", mount: true, indexed: true},
		{name: "legacy_mount", legacy: true, mount: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := openRetirementFixture(t, nil, tt.indexed)
			source := f.export.URL
			if tt.legacy {
				legacy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/move-manifest" {
						http.NotFound(w, r)
						return
					}
					f.export.Config.Handler.ServeHTTP(w, r)
				}))
				t.Cleanup(legacy.Close)
				source = legacy.URL
			}
			status := f.copyFrom(t, source, "", tt.mount, false)
			if (status.Journal == nil) != tt.legacy || status.CoverageMount != tt.mount {
				t.Fatalf("unexpected copy path: %+v", status)
			}
			f.activation(t, status)
			f.activation(t, f.reopen(t, status.ID, false))
			f.assertView(t, true)
		})
	}
}

func TestMoveRetirementInterruptions(t *testing.T) {
	t.Run("before_acknowledgement", func(t *testing.T) {
		f := openRetirementFixture(t, nil, false)
		f.replaceParts(t)
		first := f.copy(t, true)
		status := f.reopen(t, first.ID, false)
		if status.Done || status.Activation != nil || status.PartsDone != status.PartsTotal || status.Phase != "active" {
			t.Fatalf("expected installed files without activation: %+v", status)
		}
		f.assertView(t, true)
		resumed := f.copyFrom(t, "", first.ID, false, false)
		if resumed.Journal == nil || resumed.ID != first.ID {
			t.Fatalf("expected to resume journal move %s: %+v", first.ID, resumed)
		}
		f.activation(t, resumed)
		f.activation(t, f.reopen(t, first.ID, false))
		f.assertView(t, true)
	})
	t.Run("after_acknowledgement_before_record", func(t *testing.T) {
		f := openRetirementFixture(t, nil, false)
		f.replaceParts(t)
		status := f.copy(t, false)
		f.assertView(t, true)
		f.reopen(t, status.ID, true)
		f.assertView(t, false)
		// Once replayed, the retired coverage no longer needs the receiver.
		f.reopen(t, status.ID, false)
		f.assertView(t, false)
	})
	t.Run("late_merge", func(t *testing.T) {
		written, resume := make(chan struct{}), make(chan struct{})
		release := sync.OnceFunc(func() { close(resume) })
		defer release()
		pause := sync.OnceFunc(func() {
			close(written)
			<-resume
		})
		f := openRetirementFixture(t, func(stage string) {
			if stage == "merge-written" {
				pause()
			}
		}, false)
		status := f.copy(t, false)
		a := f.activation(t, status)
		done := make(chan error, 1)
		go func() {
			n, err := f.donor.Core.ForceMerge()
			if err == nil && n != 0 {
				err = fmt.Errorf("late merge published %d stale output parts", n)
			}
			done <- err
		}()
		select {
		case <-written:
		case err := <-done:
			t.Fatalf("merge did not reach publication boundary: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("merge did not write")
		}
		if err := f.donor.Core.RetireMove(a); err != nil {
			t.Fatal(err)
		}
		release()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		f.reopen(t, status.ID, false)
		f.assertView(t, false)
		if n, err := f.donor.Core.ForceMerge(); err != nil || n == 0 {
			t.Fatalf("retained coverage merge count=%d: %v", n, err)
		}
		f.reopen(t, status.ID, false)
		f.assertView(t, false)
	})
}
