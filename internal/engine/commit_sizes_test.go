package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// sizedBlobs counts stored objects and size reads and lets a test stand in for
// a read. A nil hook, or one that returns false, reads the real size.
type sizedBlobs struct {
	BlobStore
	puts, sizes atomic.Int32
	mu          sync.Mutex
	hook        func(ctx context.Context, blob string) (int64, error, bool)
}

func (b *sizedBlobs) Put(ctx context.Context, f, id string, r io.Reader) (int64, error) {
	b.puts.Add(1)
	return b.BlobStore.Put(ctx, f, id, r)
}

func (b *sizedBlobs) onSize(hook func(ctx context.Context, blob string) (int64, error, bool)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.hook = hook
	b.sizes.Store(0)
}

func (b *sizedBlobs) Size(ctx context.Context, f, id string) (int64, error) {
	b.sizes.Add(1)
	b.mu.Lock()
	hook := b.hook
	b.mu.Unlock()
	if hook != nil {
		if n, e, ok := hook(ctx, id); ok {
			return n, e
		}
	}
	return b.BlobStore.Size(ctx, f, id)
}

// once runs fn during the next size read.
func (b *sizedBlobs) once(fn func()) {
	var ran sync.Once
	b.onSize(func(context.Context, string) (int64, error, bool) { ran.Do(fn); return 0, nil, false })
}

// openTransactions counts transactions in progress and can run a hook after
// the next read-only one.
type openTransactions struct {
	testStore
	open      atomic.Int32
	afterRead func()
}

func (m *openTransactions) Transaction(ctx context.Context, fn func(*Metadata) error) error {
	m.open.Add(1)
	e := m.testStore.Transaction(ctx, fn)
	m.open.Add(-1)
	if scope, _ := ScopeFromContext(ctx); scope.ReadOnly && m.afterRead != nil {
		h := m.afterRead
		m.afterRead = nil
		h()
	}
	return e
}

func sizedServer(t testing.TB) (*Server, *sizedBlobs) {
	t.Helper()
	s, _ := testServer(t)
	b := &sizedBlobs{BlobStore: s.Blobs}
	s.Blobs = b
	return s, b
}

// uploaded reserves and uploads one file and returns the mutation that
// publishes it.
func uploaded(t testing.TB, c Client, f Folder, k FolderKey, p string) (Mutation, Ticket) {
	t.Helper()
	ctx := context.Background()
	pid, _ := PathID(k, f.ID, p)
	ticket, e := c.Reserve(ctx, f.ID, UploadRequest{PathID: pid, SealedSize: SealedSize(int64(len(p)))})
	if e != nil {
		t.Fatal(e)
	}
	var sealed bytes.Buffer
	if e = SealContent(&sealed, strings.NewReader(p), k, f.ID, ticket.BlobID, pid); e != nil {
		t.Fatal(e)
	}
	if e = c.Upload(ctx, f.ID, ticket, &sealed); e != nil {
		t.Fatal(e)
	}
	meta, e := SealMetadata(k, f.ID, pid, FileMetadata{Path: p, BlobID: ticket.BlobID, Size: int64(len(p)), Mode: 0600, Hash: hashBytes([]byte(p))})
	if e != nil {
		t.Fatal(e)
	}
	return Mutation{PathID: pid, TicketID: ticket.ID, Metadata: meta}, ticket
}

func wantVersion(t testing.TB, c Client, f Folder, want uint64) {
	t.Helper()
	got, e := c.GetFolder(context.Background(), f.ID)
	if e != nil || got.Version != want {
		t.Fatalf("folder is at version %d (%v), want %d", got.Version, e, want)
	}
}

// recordCommitSleeps replaces the wait between commit attempts.
func recordCommitSleeps(t testing.TB) *atomic.Int32 {
	t.Helper()
	var n atomic.Int32
	commitSleep = func(context.Context, time.Duration) error { n.Add(1); return nil }
	t.Cleanup(func() { commitSleep = sleepFor })
	return &n
}

func TestCommitReadsSizesTogether(t *testing.T) {
	s, b := sizedServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	var muts []Mutation
	for i := range 64 {
		m, _ := uploaded(t, c, f, k, fmt.Sprintf("file-%d", i))
		muts = append(muts, m)
	}
	var now, most atomic.Int32
	entered, gate := make(chan struct{}, 64), make(chan struct{})
	b.onSize(func(ctx context.Context, _ string) (int64, error, bool) {
		n := now.Add(1)
		for old := most.Load(); n > old && !most.CompareAndSwap(old, n); old = most.Load() {
		}
		entered <- struct{}{}
		select {
		case <-gate:
		case <-ctx.Done():
		}
		now.Add(-1)
		return 0, ctx.Err(), ctx.Err() != nil
	})
	done := make(chan error, 1)
	go func() {
		_, e := c.Commit(context.Background(), f.ID, muts)
		done <- e
	}()
	for range sizeReads {
		select {
		case <-entered:
		case e := <-done:
			t.Fatalf("the sizes were not read together: %v", e)
		}
	}
	for range 10000 {
		runtime.Gosched()
	}
	close(gate)
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	if most.Load() != 8 || b.sizes.Load() != 64 {
		t.Fatalf("%d reads at once and %d in all, want 8 and 64", most.Load(), b.sizes.Load())
	}
	wantVersion(t, c, f, 1)
}

func TestCommitHoldsNothingWhileItReadsSizes(t *testing.T) {
	s, b := sizedServer(t)
	m := &openTransactions{testStore: s.Meta.(testStore)}
	s.Meta = m
	c := s.Client(owner)
	f, k := sharedFor(t, c)
	writer := Principal{owner.Tenant, "writer"}
	if e := c.Grant(context.Background(), f.ID, writer, Writer); e != nil {
		t.Fatal(e)
	}
	slow, ticket := uploaded(t, c, f, k, "slow")
	entered, gate := make(chan int32, 1), make(chan struct{})
	b.onSize(func(ctx context.Context, blob string) (int64, error, bool) {
		if blob != ticket.BlobID {
			return 0, nil, false
		}
		entered <- m.open.Load()
		select {
		case <-gate:
			return 0, nil, false
		case <-ctx.Done():
			return 0, ctx.Err(), true
		}
	})
	done := make(chan error, 1)
	go func() {
		_, e := c.Commit(context.Background(), f.ID, []Mutation{slow})
		done <- e
	}()
	if open := <-entered; open != 0 {
		t.Errorf("%d transactions open during the size read", open)
	}
	put(t, c, f, k, "same caller", 0, []byte("x"))
	put(t, s.Client(writer), f, k, "another caller", 0, []byte("y"))
	close(gate)
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	wantVersion(t, c, f, 3)
}

func TestTransientSizeErrorKeepsTheTickets(t *testing.T) {
	for name, cause := range map[string]error{
		"provider": errors.New("503"),
		"deadline": context.DeadlineExceeded,
		"canceled": context.Canceled,
		"invalid":  ErrInvalid,
		"denied":   ErrDenied,
		"limit":    &LimitError{Limit: "x", Maximum: 1, Requested: 2},
	} {
		t.Run(name, func(t *testing.T) {
			eachTransport(t, func(t *testing.T, s *Server, c Client) {
				b := &sizedBlobs{BlobStore: s.Blobs}
				s.Blobs = b
				f, k := folderFor(t, c, Limits{})
				var muts []Mutation
				var middle string
				for i := range 3 {
					m, ticket := uploaded(t, c, f, k, fmt.Sprint(i))
					muts = append(muts, m)
					if i == 1 {
						middle = ticket.BlobID
					}
				}
				puts := b.puts.Load()
				b.onSize(func(_ context.Context, blob string) (int64, error, bool) { return 0, cause, blob == middle })
				_, e := c.Commit(context.Background(), f.ID, muts)
				var limit *LimitError
				if !errors.Is(e, ErrBusy) || errors.Is(e, ErrInvalid) || errors.Is(e, ErrDenied) || errors.As(e, &limit) {
					t.Fatalf("want only ErrBusy, got %v", e)
				}
				wantVersion(t, c, f, 0)
				b.onSize(nil)
				if _, e = c.Commit(context.Background(), f.ID, muts); e != nil {
					t.Fatal(e)
				}
				wantVersion(t, c, f, 1)
				if b.puts.Load() != puts {
					t.Fatal("the retry stored blobs again")
				}
			})
		})
	}
}

// A refusal is the answer even when another file's size could not be read.
func TestRefusalOutranksATransientSizeError(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		missing bool
		want    error
	}{"missing blob": {true, ErrInvalid}, "conflict": {false, ErrConflict}} {
		t.Run(name, func(t *testing.T) {
			s, b := sizedServer(t)
			c := s.Client(owner)
			f, k := folderFor(t, c, Limits{})
			flaky, ticket := uploaded(t, c, f, k, "flaky")
			other, _ := uploaded(t, c, f, k, "other")
			if !tc.missing {
				row := put(t, c, f, k, "winner", 0, []byte("w"))
				other = Mutation{PathID: row.PathID, Deleted: true, BaseVersion: row.Version + 1}
			}
			b.onSize(func(_ context.Context, blob string) (int64, error, bool) {
				if blob == ticket.BlobID {
					return 0, errors.New("503"), true
				}
				return 0, os.ErrNotExist, true
			})
			before, _ := c.GetFolder(ctx, f.ID)
			for _, batch := range [][]Mutation{{flaky, other}, {other, flaky}} {
				// Reads stop at the first passing failure, so the missing blob
				// may go unread; it is never published either way.
				if _, e := c.Commit(ctx, f.ID, batch); !errors.Is(e, tc.want) && !(tc.missing && errors.Is(e, ErrBusy)) {
					t.Fatalf("got %v, want %v", e, tc.want)
				}
			}
			wantVersion(t, c, f, before.Version)
		})
	}
}

func TestTransientSizeErrorStopsTheRest(t *testing.T) {
	s, b := sizedServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	var muts []Mutation
	for i := range 64 {
		m, _ := uploaded(t, c, f, k, fmt.Sprint(i))
		muts = append(muts, m)
	}
	b.onSize(func(context.Context, string) (int64, error, bool) { return 0, errors.New("down"), true })
	_, e := c.Commit(context.Background(), f.ID, muts)
	if !errors.Is(e, ErrBusy) || !strings.Contains(e.Error(), "down") {
		t.Fatal(e)
	}
	if n := b.sizes.Load(); n > sizeReads {
		t.Fatalf("%d reads of a failing store", n)
	}
}

func TestCallerCancelsDuringSizes(t *testing.T) {
	s, b := sizedServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	m, _ := uploaded(t, c, f, k, "a")
	ctx, cancel := context.WithCancel(context.Background())
	b.once(cancel)
	if _, e := c.Commit(ctx, f.ID, []Mutation{m}); !errors.Is(e, context.Canceled) || errors.Is(e, ErrInvalid) {
		t.Fatal(e)
	}
	b.onSize(nil)
	if _, e := c.Commit(context.Background(), f.ID, []Mutation{m}); e != nil {
		t.Fatal(e)
	}
}

func TestMissingOrWrongSizeIsInvalid(t *testing.T) {
	for name, hook := range map[string]func(string) (int64, error, bool){
		"missing": func(string) (int64, error, bool) { return 0, os.ErrNotExist, true },
		"wrapped": func(string) (int64, error, bool) { return 0, fmt.Errorf("head: %w", os.ErrNotExist), true },
		"short":   func(string) (int64, error, bool) { return 1, nil, true },
		"long":    func(string) (int64, error, bool) { return 1 << 30, nil, true },
	} {
		t.Run(name, func(t *testing.T) {
			eachTransport(t, func(t *testing.T, s *Server, c Client) {
				b := &sizedBlobs{BlobStore: s.Blobs}
				s.Blobs = b
				f, k := folderFor(t, c, Limits{})
				good, _ := uploaded(t, c, f, k, "good")
				bad, ticket := uploaded(t, c, f, k, "bad")
				b.onSize(func(_ context.Context, blob string) (int64, error, bool) {
					if blob != ticket.BlobID {
						return 0, nil, false
					}
					return hook(blob)
				})
				if _, e := c.Commit(context.Background(), f.ID, []Mutation{good, bad}); !errors.Is(e, ErrInvalid) || errors.Is(e, ErrBusy) {
					t.Fatal(e)
				}
				wantVersion(t, c, f, 0)
				if _, e := c.Commit(context.Background(), f.ID, []Mutation{good}); e != nil {
					t.Fatal(e)
				}
			})
		})
	}
}

// A repeated commit must still read as a conflict: that is how a client whose
// reply was lost learns its first copy landed.
func TestRepeatedCommitIsAConflict(t *testing.T) {
	s, b := sizedServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	m, _ := uploaded(t, c, f, k, "a")
	if _, e := c.Commit(context.Background(), f.ID, []Mutation{m}); e != nil {
		t.Fatal(e)
	}
	b.onSize(nil)
	var conflict *ConflictError
	if _, e := c.Commit(context.Background(), f.ID, []Mutation{m}); !errors.As(e, &conflict) || len(conflict.Paths) != 1 {
		t.Fatal(e)
	}
	if b.sizes.Load() != 0 {
		t.Fatal("a consumed ticket caused a size read")
	}
}

func TestRefusedCommitsReadNoSizes(t *testing.T) {
	ctx := context.Background()
	writer, reader := Principal{"tenant", "writer"}, Principal{"tenant", "reader"}
	type world struct {
		s         *Server
		f         Folder
		k         FolderKey
		good, mut Mutation
		ticket    Ticket
	}
	as := func(p Principal) func(*testing.T, world) error {
		return func(t *testing.T, w world) error {
			_, e := w.s.Client(p).Commit(ctx, w.f.ID, []Mutation{w.good, w.mut})
			return e
		}
	}
	with := func(change func(w *world)) func(*testing.T, world) error {
		return func(t *testing.T, w world) error { change(&w); return as(owner)(t, w) }
	}
	for name, tc := range map[string]struct {
		run  func(*testing.T, world) error
		want error
	}{
		"reader":             {as(reader), ErrDenied},
		"ungranted":          {as(Principal{"tenant", "nobody"}), ErrDenied},
		"other tenant":       {as(Principal{"elsewhere", "owner"}), ErrDenied},
		"anonymous":          {as(Principal{}), ErrDenied},
		"another's ticket":   {as(writer), ErrDenied},
		"unknown ticket":     {with(func(w *world) { w.mut.TicketID = randomID() }), ErrDenied},
		"no ticket":          {with(func(w *world) { w.mut.TicketID = "" }), ErrDenied},
		"ticket of the path": {with(func(w *world) { w.mut.TicketID = w.good.TicketID }), ErrDenied},
		"short metadata":     {with(func(w *world) { w.mut.Metadata = w.mut.Metadata[:27] }), ErrInvalid},
		"long metadata":      {with(func(w *world) { w.mut.Metadata = make([]byte, 16385) }), ErrInvalid},
		"bad path":           {with(func(w *world) { w.mut.PathID = "x" }), ErrInvalid},
		"same path twice":    {with(func(w *world) { w.mut = w.good }), ErrInvalid},
		"delete with ticket": {with(func(w *world) { w.mut.Deleted, w.mut.Metadata = true, nil }), ErrInvalid},
		"another folder": {func(t *testing.T, w world) error {
			other, _ := folderFor(t, w.s.Client(owner), Limits{})
			w.f = other
			return as(owner)(t, w)
		}, ErrDenied},
		"oversized batch": {func(t *testing.T, w world) error {
			batch := []Mutation{w.good, w.mut}
			for i := range 255 {
				batch = append(batch, Mutation{PathID: fmt.Sprintf("%064x", i), Deleted: true})
			}
			_, e := w.s.Client(owner).Commit(ctx, w.f.ID, batch)
			return e
		}, ErrInvalid},
		"not uploaded": {func(t *testing.T, w world) error {
			pid, _ := PathID(w.k, w.f.ID, "pending")
			ticket, e := w.s.Client(owner).Reserve(ctx, w.f.ID, UploadRequest{PathID: pid, SealedSize: 1})
			if e != nil {
				t.Fatal(e)
			}
			w.mut.PathID, w.mut.TicketID = pid, ticket.ID
			return as(owner)(t, w)
		}, ErrDenied},
		"reader with a ticket": {func(t *testing.T, w world) error {
			if e := w.s.Meta.Transaction(ctx, func(m *Metadata) error {
				for _, id := range []string{w.good.TicketID, w.mut.TicketID} {
					v := m.Tickets[id]
					v.Principal = reader
					m.Tickets[id] = v
				}
				return nil
			}); e != nil {
				t.Fatal(e)
			}
			return as(reader)(t, w)
		}, ErrDenied},
		"stale epoch": {func(t *testing.T, w world) error {
			if e := w.s.Client(owner).Revoke(ctx, w.f.ID, reader); e != nil {
				t.Fatal(e)
			}
			return as(owner)(t, w)
		}, ErrDenied},
		"cancelled": {func(t *testing.T, w world) error {
			if e := w.s.Client(owner).CancelUpload(ctx, w.f.ID, w.ticket.ID); e != nil {
				t.Fatal(e)
			}
			return as(owner)(t, w)
		}, ErrDenied},
		"expired": {func(t *testing.T, w world) error {
			w.s.Now = func() time.Time { return time.Now().Add(time.Hour) }
			return as(owner)(t, w)
		}, ErrExpired},
		"deleted folder": {func(t *testing.T, w world) error {
			if e := w.s.Client(owner).DeleteFolder(ctx, w.f.ID); e != nil {
				t.Fatal(e)
			}
			return as(owner)(t, w)
		}, ErrDenied},
	} {
		t.Run(name, func(t *testing.T) {
			s, b := sizedServer(t)
			c := s.Client(owner)
			w := world{s: s}
			w.f, w.k = sharedFor(t, c)
			for p, role := range map[Principal]Role{writer: Writer, reader: Reader} {
				if e := c.Grant(ctx, w.f.ID, p, role); e != nil {
					t.Fatal(e)
				}
			}
			w.good, _ = uploaded(t, c, w.f, w.k, "good")
			w.mut, w.ticket = uploaded(t, c, w.f, w.k, "other")
			b.onSize(nil)
			if e := tc.run(t, w); !errors.Is(e, tc.want) {
				t.Fatalf("got %v, want %v", e, tc.want)
			}
			if n := b.sizes.Load(); n != 0 {
				t.Fatalf("%d size reads", n)
			}
		})
	}
}

func TestCommitDecidesAfterTheSizes(t *testing.T) {
	ctx := context.Background()
	writer := Principal{"tenant", "writer"}
	edit := func(s *Server, id string, change func(*Ticket)) error {
		return s.Meta.Transaction(ctx, func(m *Metadata) error {
			v := m.Tickets[id]
			change(&v)
			m.Tickets[id] = v
			return nil
		})
	}
	for name, tc := range map[string]struct {
		change func(s *Server, f Folder, t Ticket) error
		want   error
	}{
		"nothing": {func(*Server, Folder, Ticket) error { return nil }, nil},
		"collection": {func(s *Server, f Folder, _ Ticket) error {
			return s.CollectGarbage(ctx)
		}, nil},
		"cancelled": {func(s *Server, f Folder, t Ticket) error {
			return s.Client(writer).CancelUpload(ctx, f.ID, t.ID)
		}, ErrDenied},
		"cancelled and collected": {func(s *Server, f Folder, t Ticket) error {
			return errors.Join(s.Client(writer).CancelUpload(ctx, f.ID, t.ID), s.CollectGarbage(ctx))
		}, ErrDenied},
		"expired": {func(s *Server, _ Folder, t Ticket) error {
			return edit(s, t.ID, func(v *Ticket) { v.Expires = time.Now().Add(-time.Second) })
		}, ErrExpired},
		"expired and collected": {func(s *Server, _ Folder, t Ticket) error {
			return errors.Join(edit(s, t.ID, func(v *Ticket) { v.Expires = time.Now().Add(-time.Second) }), s.CollectGarbage(ctx))
		}, ErrDenied},
		"revoked": {func(s *Server, f Folder, _ Ticket) error {
			return s.Client(owner).Revoke(ctx, f.ID, writer)
		}, ErrDenied},
		"downgraded": {func(s *Server, f Folder, _ Ticket) error {
			return s.Client(owner).Grant(ctx, f.ID, writer, Reader)
		}, ErrDenied},
		"new epoch": {func(s *Server, f Folder, _ Ticket) error {
			return s.Client(owner).Grant(ctx, f.ID, Principal{"tenant", "third"}, Reader)
		}, ErrDenied},
		"deleted folder": {func(s *Server, f Folder, _ Ticket) error {
			return s.Client(owner).DeleteFolder(ctx, f.ID)
		}, ErrDenied},
		"lowered limit": {func(s *Server, f Folder, _ Ticket) error {
			l := f.Limits
			l.MaxFileBytes = 1
			return s.Client(owner).SetLimits(ctx, f.ID, l)
		}, &LimitError{}},
		"another blob": {func(s *Server, _ Folder, t Ticket) error {
			return edit(s, t.ID, func(v *Ticket) { v.BlobID = randomID() })
		}, ErrBusy},
		"another size": {func(s *Server, _ Folder, t Ticket) error {
			return edit(s, t.ID, func(v *Ticket) { v.SealedSize++ })
		}, ErrInvalid},
		"another base": {func(s *Server, _ Folder, t Ticket) error {
			return edit(s, t.ID, func(v *Ticket) { v.BaseVersion++ })
		}, ErrDenied},
	} {
		t.Run(name, func(t *testing.T) {
			s, b := sizedServer(t)
			f, k := sharedFor(t, s.Client(owner))
			if e := s.Client(owner).Grant(ctx, f.ID, writer, Writer); e != nil {
				t.Fatal(e)
			}
			c := s.Client(writer)
			m, ticket := uploaded(t, c, f, k, "raced")
			var changed error
			b.once(func() { changed = tc.change(s, f, ticket) })
			_, e := c.Commit(ctx, f.ID, []Mutation{m})
			if changed != nil {
				t.Fatal(changed)
			}
			var limit *LimitError
			switch {
			case tc.want == nil:
				if e != nil {
					t.Fatal(e)
				}
				wantVersion(t, s.Client(owner), f, 1)
				r, e := c.Download(ctx, f.ID, ticket.BlobID)
				if e != nil {
					t.Fatal(e)
				}
				r.Close()
				return
			case errors.As(tc.want, &limit):
				if !errors.As(e, &limit) {
					t.Fatal(e)
				}
			case !errors.Is(e, tc.want):
				t.Fatalf("got %v, want %v", e, tc.want)
			}
			if name != "deleted folder" {
				wantVersion(t, s.Client(owner), f, 0)
			}
		})
	}
}

// The ticket finishes uploading after the reads found nothing to size. Its
// stored size is unknown, so the commit may not pass.
func TestUnreadSizeNeverPasses(t *testing.T) {
	s, b := sizedServer(t)
	m := &openTransactions{testStore: s.Meta.(testStore)}
	s.Meta = m
	ctx := context.Background()
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	mut, ticket := uploaded(t, c, f, k, "late")
	setUploaded := func(v bool) {
		if e := s.Meta.Transaction(ctx, func(m *Metadata) error {
			x := m.Tickets[ticket.ID]
			x.Uploaded = v
			m.Tickets[ticket.ID] = x
			return nil
		}); e != nil {
			t.Fatal(e)
		}
	}
	setUploaded(false)
	m.afterRead = func() { setUploaded(true) }
	b.onSize(nil)
	if _, e := c.Commit(ctx, f.ID, []Mutation{mut}); !errors.Is(e, ErrBusy) {
		t.Fatal(e)
	}
	if b.sizes.Load() != 0 {
		t.Fatal("a size was read for a ticket that was not uploaded")
	}
	wantVersion(t, c, f, 0)
	if _, e := c.Commit(ctx, f.ID, []Mutation{mut}); e != nil {
		t.Fatal(e)
	}
}

func TestReplicaRetriesACommitWithoutUploadingAgain(t *testing.T) {
	eachTransport(t, func(t *testing.T, s *Server, c Client) {
		sleeps := recordCommitSleeps(t)
		b := &sizedBlobs{BlobStore: s.Blobs}
		s.Blobs = b
		f, k := folderFor(t, c, Limits{})
		dir := filepath.Join(t.TempDir(), "r")
		r := tempReplica(t, c, f, k, dir, "r")
		for _, name := range []string{"a", "b", "c"} {
			writeTreeFile(t, filepath.Join(dir, name), name)
		}
		b.onSize(func(context.Context, string) (int64, error, bool) {
			return 0, errors.New("503"), sleeps.Load() < 2
		})
		if e := r.Sync(syncCtx); e != nil {
			t.Fatal(e)
		}
		if got := remoteFiles(t, c, f, k); len(got) != 3 {
			t.Fatal(got)
		}
		if b.puts.Load() != 3 || sleeps.Load() != 2 {
			t.Fatalf("%d blobs stored after %d waits, want 3 after 2", b.puts.Load(), sleeps.Load())
		}
	})
}

func TestReplicaGivesUpOnABusyCommitAndRecovers(t *testing.T) {
	sleeps := recordCommitSleeps(t)
	s, b := sizedServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	dir := filepath.Join(t.TempDir(), "r")
	r := tempReplica(t, c, f, k, dir, "r")
	writeTreeFile(t, filepath.Join(dir, "a"), "a")
	b.onSize(func(context.Context, string) (int64, error, bool) { return 0, errors.New("503"), true })
	if e := r.Sync(syncCtx); !errors.Is(e, ErrBusy) {
		t.Fatal(e)
	}
	if int(sleeps.Load()) != len(commitWaits) || int(b.sizes.Load()) != len(commitWaits)+1 {
		t.Fatalf("%d waits and %d attempts", sleeps.Load(), b.sizes.Load())
	}
	b.onSize(nil)
	if e := r.Sync(syncCtx); e != nil {
		t.Fatal(e)
	}
	if got := remoteFiles(t, c, f, k); got["a"] != "a" {
		t.Fatal(got)
	}
}

func TestCommitRetryStopsWithItsContext(t *testing.T) {
	s, b := sizedServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	m, _ := uploaded(t, c, f, k, "a")
	b.onSize(func(context.Context, string) (int64, error, bool) { return 0, errors.New("503"), true })
	ctx, cancel := context.WithCancel(context.Background())
	commitSleep = func(ctx context.Context, _ time.Duration) error { cancel(); return sleepFor(ctx, time.Hour) }
	t.Cleanup(func() { commitSleep = sleepFor })
	_, e := commitPatiently(ctx, c, f.ID, []Mutation{m})
	if !errors.Is(e, context.Canceled) || !errors.Is(e, ErrBusy) || b.sizes.Load() != 1 {
		t.Fatal(e, b.sizes.Load())
	}
	// Any other answer is final.
	b.onSize(func(context.Context, string) (int64, error, bool) { return 0, os.ErrNotExist, true })
	if _, e = commitPatiently(context.Background(), c, f.ID, []Mutation{m}); !errors.Is(e, ErrInvalid) || b.sizes.Load() != 1 {
		t.Fatal(e, b.sizes.Load())
	}
}

func TestImportRetriesACommitWithoutUploadingAgain(t *testing.T) {
	eachTransport(t, func(t *testing.T, s *Server, c Client) {
		sleeps := recordCommitSleeps(t)
		b := &sizedBlobs{BlobStore: s.Blobs}
		s.Blobs = b
		f, k := folderFor(t, c, Limits{})
		b.onSize(func(context.Context, string) (int64, error, bool) {
			return 0, errors.New("503"), sleeps.Load() < 1
		})
		got, e := runImport(t, c, f, k, []importFile{{path: "a", data: "1"}, {path: "b", data: "2"}})
		if e != nil {
			t.Fatal(e)
		}
		wantStates(t, got, map[string]string{"a": ImportImported, "b": ImportImported})
		if b.puts.Load() != 2 || sleeps.Load() != 1 {
			t.Fatalf("%d blobs stored after %d waits", b.puts.Load(), sleeps.Load())
		}
	})
}

// repeatUploads sends every upload twice, as a transport that lost the first
// reply does.
type repeatUploads struct{ Client }

func (c repeatUploads) Upload(ctx context.Context, id string, t Ticket, r io.Reader) error {
	body, e := io.ReadAll(r)
	if e != nil {
		return e
	}
	if e = c.Client.Upload(ctx, id, t, bytes.NewReader(body)); e != nil {
		return e
	}
	return c.Client.Upload(ctx, id, t, bytes.NewReader(body))
}

func TestRepeatedUploadSucceedsWithoutStoringAgain(t *testing.T) {
	eachTransport(t, func(t *testing.T, s *Server, c Client) {
		b := &sizedBlobs{BlobStore: s.Blobs}
		s.Blobs = b
		f, k := folderFor(t, c, Limits{})
		dir := filepath.Join(t.TempDir(), "r")
		r := tempReplica(t, repeatUploads{c}, f, k, dir, "r")
		// Past the 256 KB a Go server drains by itself.
		big := strings.Repeat("0123456789abcdef", 1<<16)
		writeTreeFile(t, filepath.Join(dir, "big"), big)
		writeTreeFile(t, filepath.Join(dir, "empty"), "")
		if e := r.Sync(syncCtx); e != nil {
			t.Fatal(e)
		}
		if got := remoteFiles(t, c, f, k); got["big"] != big || len(got) != 2 {
			t.Fatal("content lost")
		}
		if b.puts.Load() != 2 {
			t.Fatalf("stored %d blobs, want 2", b.puts.Load())
		}
	})
}

// streamOnly hides a reader's length, as a replica's pipe does.
type streamOnly struct{ io.Reader }

func TestRepeatedUploadKeepsItsChecks(t *testing.T) {
	ctx := context.Background()
	writer := Principal{"tenant", "writer"}
	for name, tc := range map[string]struct {
		as     Principal
		body   string
		before func(s *Server, f Folder, t Ticket) error
		during func(s *Server, f Folder) error // after two bytes
		after  func(s *Server, f Folder) error // at the body's end
		want   error
	}{
		"same":              {as: writer, body: "1234"},
		"other bytes":       {as: writer, body: "abcd"},
		"short":             {as: writer, body: "123", want: ErrInvalid},
		"long":              {as: writer, body: "12345", want: ErrInvalid},
		"empty":             {as: writer, body: "", want: ErrInvalid},
		"another principal": {as: owner, body: "1234", want: ErrDenied},
		"cancelled": {as: writer, body: "1234", want: ErrDenied, before: func(s *Server, f Folder, t Ticket) error {
			return s.Client(writer).CancelUpload(ctx, f.ID, t.ID)
		}},
		"expired": {as: writer, body: "1234", want: ErrExpired, before: func(s *Server, _ Folder, _ Ticket) error {
			s.Now = func() time.Time { return time.Now().Add(time.Hour) }
			return nil
		}},
		"revoked": {as: writer, body: "1234", want: ErrDenied, before: func(s *Server, f Folder, _ Ticket) error {
			return s.Client(owner).Revoke(ctx, f.ID, writer)
		}},
		"renewed midway": {as: writer, body: "1234", during: func(s *Server, _ Folder) error {
			s.Now = func() time.Time { return time.Now().Add(4 * time.Minute) }
			return nil
		}, after: func(s *Server, _ Folder) error {
			s.Now = func() time.Time { return time.Now().Add(8 * time.Minute) }
			return nil
		}},
		"revoked at the end": {as: writer, body: "1234", want: ErrDenied, after: func(s *Server, f Folder) error {
			return s.Client(owner).Revoke(ctx, f.ID, writer)
		}},
		"revoked midway": {as: writer, body: "1234", want: ErrDenied, during: func(s *Server, f Folder) error {
			return s.Client(owner).Revoke(ctx, f.ID, writer)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			s, b := sizedServer(t)
			f, k := sharedFor(t, s.Client(owner))
			if e := s.Client(owner).Grant(ctx, f.ID, writer, Writer); e != nil {
				t.Fatal(e)
			}
			pid, _ := PathID(k, f.ID, "a")
			ticket, e := s.Client(writer).Reserve(ctx, f.ID, UploadRequest{PathID: pid, SealedSize: 4})
			if e != nil {
				t.Fatal(e)
			}
			if e = s.Client(writer).Upload(ctx, f.ID, ticket, strings.NewReader("1234")); e != nil {
				t.Fatal(e)
			}
			if tc.before != nil {
				if e = tc.before(s, f, ticket); e != nil {
					t.Fatal(e)
				}
			}
			var body io.Reader = streamOnly{strings.NewReader(tc.body)}
			at := func(hook func(*Server, Folder) error) io.Reader {
				return readerFunc(func([]byte) (int, error) {
					if hook != nil {
						if e := hook(s, f); e != nil {
							t.Error(e)
						}
					}
					return 0, io.EOF
				})
			}
			if tc.during != nil || tc.after != nil {
				half := len(tc.body) / 2
				body = io.MultiReader(strings.NewReader(tc.body[:half]), at(tc.during), strings.NewReader(tc.body[half:]), at(tc.after))
			}
			if e = s.Client(tc.as).Upload(ctx, f.ID, ticket, body); !errors.Is(e, tc.want) {
				t.Fatalf("got %v, want %v", e, tc.want)
			}
			if b.puts.Load() != 1 {
				t.Fatal("stored the blob again")
			}
			r, e := b.Open(ctx, f.ID, ticket.BlobID)
			if e != nil {
				t.Fatal(e)
			}
			defer r.Close()
			if got, _ := io.ReadAll(r); string(got) != "1234" {
				t.Fatalf("stored %q", got)
			}
		})
	}
}

func TestRepeatedUploadReadsNoMoreThanItsSize(t *testing.T) {
	s, _ := sizedServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	_, ticket := uploaded(t, c, f, k, "a")
	var read int64
	endless := readerFunc(func(p []byte) (int, error) {
		read += int64(len(p))
		if read > 1<<20 {
			return 0, errors.New("read past the upload's size")
		}
		return len(p), nil
	})
	if e := c.Upload(context.Background(), f.ID, ticket, endless); !errors.Is(e, ErrInvalid) || read > ticket.SealedSize+1 {
		t.Fatalf("read %d of %d: %v", read, ticket.SealedSize, e)
	}
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }
