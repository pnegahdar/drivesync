package engine

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pnegahdar/drivesync/internal/embedpg"
)

// gcBlobs records deletes and lets a test act inside them.
type gcBlobs struct {
	*MemoryBlobStore
	mu       sync.Mutex
	attempts []string
	onDelete func(key string) error
	after    func()
}

func (b *gcBlobs) Delete(ctx context.Context, folder, id string) error {
	key := folder + "/" + id
	b.mu.Lock()
	b.attempts = append(b.attempts, key)
	h, after := b.onDelete, b.after
	b.mu.Unlock()
	if h != nil {
		if e := h(key); e != nil {
			return e
		}
	}
	e := b.MemoryBlobStore.Delete(ctx, folder, id)
	if after != nil {
		after()
	}
	return e
}
func (b *gcBlobs) take() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := b.attempts
	b.attempts = nil
	return out
}

// gcPages runs hooks around the pages and transactions of a pass, and keeps
// the most rows any of them read.
type gcPages struct {
	testStore
	mu          sync.Mutex
	most        int
	afterPage   func(keys []string)
	garbageFail func() error
	confirmFail func(keys []string) error
}

func (m *gcPages) saw(n int) {
	m.mu.Lock()
	m.most = max(m.most, n)
	m.mu.Unlock()
}
func (m *gcPages) garbagePage(ctx context.Context, now int64, after, until dueKey, limit int) ([]dueKey, error) {
	if m.garbageFail != nil {
		if e := m.garbageFail(); e != nil {
			return nil, e
		}
	}
	keys, e := m.testStore.garbagePage(ctx, now, after, until, limit)
	m.saw(len(keys))
	if h := m.afterPage; h != nil && len(keys) > 0 {
		m.afterPage = nil
		ids := make([]string, len(keys))
		for i, k := range keys {
			ids[i] = k.id
		}
		h(ids)
	}
	return keys, e
}
func (m *gcPages) unreferencedGarbage(ctx context.Context, folder string, keys []string) (map[string]int64, error) {
	if m.confirmFail != nil {
		if e := m.confirmFail(keys); e != nil {
			return nil, e
		}
	}
	v, e := m.testStore.unreferencedGarbage(ctx, folder, keys)
	m.saw(len(v))
	return v, e
}
func (m *gcPages) ticketPage(ctx context.Context, now int64, after, until dueKey, limit int) ([]surveyedTicket, error) {
	v, e := m.testStore.ticketPage(ctx, now, after, until, limit)
	m.saw(len(v))
	return v, e
}
func (m *gcPages) deletedFolders(ctx context.Context, after, until string, limit int) ([]deletedFolder, error) {
	v, e := m.testStore.deletedFolders(ctx, after, until, limit)
	m.saw(len(v))
	return v, e
}
func (m *gcPages) tombstonePage(ctx context.Context, after, until tombstoneKey, cutoff int64, limit int) ([]tombstone, error) {
	v, e := m.testStore.tombstonePage(ctx, after, until, cutoff, limit)
	m.saw(len(v))
	return v, e
}
func (m *gcPages) Transaction(ctx context.Context, fn func(*Metadata) error) error {
	scope, _ := ScopeFromContext(ctx)
	return m.testStore.Transaction(ctx, func(v *Metadata) error {
		if scope.Folder != "" && !scope.Principal.valid() {
			n := len(v.Tickets)
			for _, rows := range v.Files {
				n = max(n, len(rows))
			}
			m.saw(max(n, len(v.Garbage)))
		}
		return fn(v)
	})
}

// phases lets a test end the phase in progress, as its time running out would.
type phases struct {
	mu     sync.Mutex
	cancel context.CancelFunc
}

func (p *phases) start(ctx context.Context) (context.Context, context.CancelFunc) {
	c, cancel := context.WithCancel(ctx)
	p.mu.Lock()
	p.cancel = cancel
	p.mu.Unlock()
	return c, cancel
}
func (p *phases) end() { p.mu.Lock(); defer p.mu.Unlock(); p.cancel() }

func gcKey(f Folder, i int) string { return f.ID + "/" + fmt.Sprintf("%032x", 1<<40+i) }

type gcFixture struct {
	t     *testing.T
	s     *Server
	m     testStore
	c     Client
	f     Folder
	k     FolderKey
	blobs *gcBlobs
	phase *phases
}

func gcFixtureFor(t *testing.T, m testStore, n int) *gcFixture {
	t.Helper()
	x := &gcFixture{t: t, m: m, blobs: &gcBlobs{MemoryBlobStore: NewMemoryBlobStore()}, phase: &phases{}}
	x.s = x.server(m)
	x.c = x.s.Client(owner)
	x.f, x.k = folderFor(t, x.c, Limits{})
	x.edit(func(v *Metadata) {
		for i := range n {
			v.Garbage[gcKey(x.f, i)] = Garbage{FolderID: x.f.ID, BlobID: gcKey(x.f, i)[33:], Owner: owner, Size: 300}
		}
	})
	for i := range n {
		if _, e := x.blobs.Put(syncCtx, x.f.ID, gcKey(x.f, i)[33:], strings.NewReader("x")); e != nil {
			t.Fatal(e)
		}
	}
	return x
}
func (x *gcFixture) server(m MetaStore) *Server {
	s := NewServer(m, x.blobs)
	s.phase = x.phase.start
	return s
}
func (x *gcFixture) edit(fn func(*Metadata)) {
	x.t.Helper()
	if e := x.m.Transaction(syncCtx, func(v *Metadata) error { fn(v); return nil }); e != nil {
		x.t.Fatal(e)
	}
}
func (x *gcFixture) wantCharged(n int) {
	x.t.Helper()
	f, e := x.c.GetFolder(syncCtx, x.f.ID)
	if e != nil {
		x.t.Fatal(e)
	}
	if f.Usage.GarbageRows != int64(n) || f.Usage.Bytes != int64(n)*300 {
		x.t.Fatalf("charged %d rows, %d bytes; want %d rows", f.Usage.GarbageRows, f.Usage.Bytes, n)
	}
}
func (x *gcFixture) stored(key string) bool {
	_, e := x.blobs.Size(syncCtx, key[:32], key[33:])
	return e == nil
}

// endAfter ends the phase once its nth delete is done.
func (x *gcFixture) endAfter(n int) {
	x.blobs.after = func() {
		if n--; n == 0 {
			x.phase.end()
		}
	}
}

func TestGarbageBacklogDrainsOverPasses(t *testing.T) {
	const n = 500
	_, m := testServer(t)
	x := gcFixtureFor(t, m, n)
	var all []string
	for pass, left := 0, n; left > 0; pass++ {
		if pass == 20 {
			t.Fatal("the backlog never drained", left)
		}
		x.endAfter(150)
		if e := x.s.CollectGarbage(syncCtx); e != nil {
			t.Fatalf("a pass that ran out of time failed: %v", e)
		}
		did := x.blobs.take()
		if want := min(150, left); len(did) != want {
			t.Fatalf("pass %d deleted %d, want %d", pass, len(did), want)
		}
		all, left = append(all, did...), left-len(did)
		x.wantCharged(left)
	}
	if !slices.IsSorted(all) || len(slices.Compact(all)) != n {
		t.Fatal("a blob was deleted twice or out of order")
	}
}

func TestTimedOutPassResumesPastFailures(t *testing.T) {
	const n = 300
	_, m := testServer(t)
	x := gcFixtureFor(t, m, n)
	fails := map[string]bool{}
	for i := range 100 {
		fails[gcKey(x.f, i)] = true
	}
	fails[gcKey(x.f, 200)] = true
	x.endAfter(50) // the 150th attempt; failures never reach it
	x.blobs.onDelete = func(key string) error {
		if fails[key] {
			return errors.New("one blob is broken")
		}
		return nil
	}
	e := x.s.CollectGarbage(syncCtx)
	if e == nil || strings.Count(e.Error(), "\n") > 20 {
		t.Fatalf("failures should be reported, and only a sample of them: %v", e)
	}
	if did := x.blobs.take(); len(did) != 150 || did[0] != gcKey(x.f, 0) {
		t.Fatal(len(did))
	}
	x.wantCharged(n - 50)
	x.blobs.after = nil
	// It resumes after the last one tried, reaches the end, and wraps round to
	// the ones that failed.
	_ = x.s.CollectGarbage(syncCtx)
	did := x.blobs.take()
	if len(did) != 250 || did[0] != gcKey(x.f, 150) || did[150] != gcKey(x.f, 0) {
		t.Fatal(len(did), did[0])
	}
	x.wantCharged(101)
	fails = nil
	if e := x.s.CollectGarbage(syncCtx); e != nil {
		t.Fatal(e)
	}
	x.wantCharged(0)
}

// Time that ran out with nothing done is worth telling the embedder about.
func TestPassThatDoesNothingIsReported(t *testing.T) {
	_, m := testServer(t)
	x := gcFixtureFor(t, m, 10)
	x.blobs.onDelete = func(string) error { x.phase.end(); return context.Canceled }
	if e := x.s.CollectGarbage(syncCtx); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	// The blob that hung is not the first one tried next.
	x.blobs.onDelete = nil
	x.blobs.take()
	if e := x.s.CollectGarbage(syncCtx); e != nil {
		t.Fatal(e)
	}
	if did := x.blobs.take(); did[0] != gcKey(x.f, 1) {
		t.Fatal(did[0])
	}
	x.wantCharged(0)
}

func TestTombstoneThatHangsIsNotTriedFirstAgain(t *testing.T) {
	_, m := testServer(t)
	x := gcFixtureFor(t, m, 0)
	key := func(i int) string { return fmt.Sprintf("%s/%032x", x.f.ID, 1<<40+i) }
	x.edit(func(v *Metadata) {
		for i := range 3 {
			pid := fmt.Sprintf("%064x", i)
			v.Files[x.f.ID][pid] = Row{FolderID: x.f.ID, PathID: pid, Deleted: true, DeletedAt: time.Now().UnixNano(), BlobID: key(i)[33:]}
		}
	})
	x.blobs.onDelete = func(string) error { x.phase.end(); return context.Canceled }
	if e := x.s.CollectGarbage(syncCtx); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	first := x.blobs.take()
	x.blobs.onDelete = nil
	if e := x.s.CollectGarbage(syncCtx); e != nil {
		t.Fatal(e)
	}
	if did := x.blobs.take(); len(first) != 1 || len(did) != 3 || did[0] == first[0] {
		t.Fatal(first, did)
	}
}

// rowTracer keeps the most rows one SELECT returned.
type rowTracer struct {
	mu   sync.Mutex
	most int64
}

func (r *rowTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}
func (r *rowTracer) TraceQueryEnd(_ context.Context, _ *pgx.Conn, d pgx.TraceQueryEndData) {
	if d.CommandTag.Select() {
		r.mu.Lock()
		r.most = max(r.most, d.CommandTag.RowsAffected())
		r.mu.Unlock()
	}
}

// read returns the most rows since the last read.
func (r *rowTracer) read() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	most := r.most
	r.most = 0
	return most
}

func TestMaintenanceReadsOnePageAtATime(t *testing.T) {
	const n = 700
	_, m := testServer(t)
	tracer := &rowTracer{}
	if pg, ok := m.(*PostgresMetaStore); ok {
		var db *sql.DB
		conn, e := embedpg.SharedDB(t).Conn(syncCtx)
		if e != nil {
			t.Fatal(e)
		}
		e = conn.Raw(func(dc any) error {
			cfg := dc.(*stdlib.Conn).Conn().Config().Copy()
			cfg.Tracer = tracer
			cfg.OnNotification = nil // the copied connection's own handler
			db = stdlib.OpenDB(*cfg)
			return nil
		})
		conn.Close()
		if e != nil {
			t.Fatal(e)
		}
		defer db.Close()
		traced, e := OpenPostgresMetaStore(syncCtx, db, pg.schema)
		if e != nil {
			t.Fatal(e)
		}
		defer traced.Close()
		m = traced
	}
	x := gcFixtureFor(t, m, n)
	gone, _ := folderFor(t, x.c, Limits{})
	clock := time.Now()
	old := clock.Add(-90 * 24 * time.Hour).UnixNano()
	x.edit(func(v *Metadata) {
		record := v.Folders[x.f.ID]
		record.Folder.Version = 1
		v.Folders[x.f.ID] = record
		for i := range n {
			id := fmt.Sprintf("%032x", i)
			v.Tickets[id] = Ticket{ID: id, FolderID: x.f.ID, BlobID: fmt.Sprintf("%032x", 2<<40+i), PathID: fmt.Sprintf("%064x", i), Principal: owner, SealedSize: 1, Uploaded: true, AuthEpoch: record.AuthEpoch, Expires: clock.Add(-time.Hour)}
			for kind, row := range []Row{
				{Deleted: true, DeletedAt: old},
				{Deleted: true, DeletedAt: clock.UnixNano(), BlobID: fmt.Sprintf("%032x", 3<<40+i)},
				{BlobID: fmt.Sprintf("%032x", 4<<40+i)},
			} {
				row.FolderID, row.PathID, row.Version = x.f.ID, fmt.Sprintf("%064x", kind*n+i), 1
				v.Files[x.f.ID][row.PathID] = row
			}
			v.Files[gone.ID][fmt.Sprintf("%064x", i)] = Row{FolderID: gone.ID, PathID: fmt.Sprintf("%064x", i), Version: 1, BlobID: fmt.Sprintf("%032x", 5<<40+i)}
		}
	})
	if e := x.c.DeleteFolder(syncCtx, gone.ID); e != nil {
		t.Fatal(e)
	}
	pages := &gcPages{testStore: m}
	x.s.Meta = pages
	tracer.read()
	for range 3 {
		if e := x.s.CollectGarbage(syncCtx); e != nil {
			t.Fatal(e)
		}
	}
	if bound := max(maintenanceBatch, m.garbageBatch()); pages.most > bound {
		t.Fatalf("a page or transaction loaded %d rows, bound %d", pages.most, bound)
	}
	if most := tracer.read(); most > 512 { // a deleted folder's rows, 512 a pass
		t.Fatalf("one query returned %d rows", most)
	} else if postgresMode() && most == 0 {
		t.Fatal("control: nothing was traced")
	}
	x.edit(func(v *Metadata) {
		if len(v.Garbage) != 0 || len(v.Tickets) != 0 || len(v.Files[x.f.ID]) != 2*n {
			t.Errorf("left %d garbage, %d tickets, %d files", len(v.Garbage), len(v.Tickets), len(v.Files[x.f.ID]))
		}
		if _, ok := v.Folders[gone.ID]; ok {
			t.Error("the deleted folder's record is left")
		}
		for _, row := range v.Files[x.f.ID] {
			if row.Deleted && (row.BlobID != "" || row.DeletedAt == old) {
				t.Errorf("tombstone not collected: %+v", row)
				break
			}
		}
	})
}

func TestRunKeepsMaintainingAfterFailures(t *testing.T) {
	_, m := testServer(t)
	x := gcFixtureFor(t, m, 200)
	broken := errors.New("the database went away")
	failed := make(chan error, 8)
	left := 3
	x.s.Meta = &gcPages{testStore: m, garbageFail: func() error {
		if left--; left >= 0 {
			return broken
		}
		return nil
	}}
	x.s.MaintenanceError = func(e error) { failed <- e }
	drained := make(chan struct{})
	count := 0
	x.blobs.onDelete = func(string) error {
		if count++; count == 200 {
			close(drained)
		}
		return nil
	}
	ctx, cancel := context.WithCancel(syncCtx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- x.s.Run(ctx, time.Millisecond) }()
	for i := range 3 { // recovery, then two passes
		select {
		case e := <-failed:
			if !errors.Is(e, broken) {
				t.Fatal(e)
			}
		case e := <-done:
			t.Fatalf("Run returned after failure %d: %v", i, e)
		case <-time.After(10 * time.Second):
			t.Fatal("no failure reported")
		}
	}
	select {
	case <-drained:
	case e := <-done:
		t.Fatal("Run returned:", e)
	case <-time.After(20 * time.Second):
		t.Fatal("nothing was collected after the failures")
	}
	cancel()
	if e := <-done; !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	if len(failed) != 0 {
		t.Fatal("a pass failed after recovery, or shutdown was reported:", <-failed)
	}
}

// Nothing that holds a blob may be overlooked, whether it was there when the
// page was read or appeared after.
func TestHeldBlobsAreNeverDeleted(t *testing.T) {
	later := time.Now().Add(time.Hour)
	holds := map[string]struct{ hold, release func(*gcFixture, string) }{
		"another authority's lease": {
			func(x *gcFixture, key string) {
				x.edit(func(v *Metadata) {
					g := v.Garbage[key]
					g.Writing, g.Writer, g.Lease = true, "another", later
					v.Garbage[key] = g
				})
			},
			func(x *gcFixture, key string) {
				x.edit(func(v *Metadata) { g := v.Garbage[key]; g.Lease = time.Time{}; v.Garbage[key] = g })
			},
		},
		"a publication here": {
			func(x *gcFixture, key string) {
				x.s.wakes.pubs.begin(key)
			},
			func(x *gcFixture, key string) {
				x.s.wakes.pubs.end(key)
			},
		},
		"a ticket": {
			func(x *gcFixture, key string) {
				x.edit(func(v *Metadata) {
					v.Tickets[key[33:]] = Ticket{ID: key[33:], FolderID: x.f.ID, BlobID: key[33:], PathID: fmt.Sprintf("%064x", 9), Principal: owner, AuthEpoch: v.Folders[x.f.ID].AuthEpoch, Expires: later}
				})
			},
			func(x *gcFixture, key string) { x.edit(func(v *Metadata) { delete(v.Tickets, key[33:]) }) },
		},
		"a live file": {
			func(x *gcFixture, key string) {
				x.edit(func(v *Metadata) {
					v.Files[x.f.ID][fmt.Sprintf("%064x", 9)] = Row{FolderID: x.f.ID, PathID: fmt.Sprintf("%064x", 9), BlobID: key[33:]}
				})
			},
			func(x *gcFixture, key string) {
				x.edit(func(v *Metadata) { delete(v.Files[x.f.ID], fmt.Sprintf("%064x", 9)) })
			},
		},
	}
	const n, held = 100, 40
	for name, h := range holds {
		for _, when := range []string{"before the page", "after the page"} {
			t.Run(name+" "+when, func(t *testing.T) {
				_, m := testServer(t)
				x := gcFixtureFor(t, m, n)
				key := gcKey(x.f, held)
				if when == "before the page" {
					h.hold(x, key) // the store itself, with its own drop
				} else {
					x.s.Meta = &gcPages{testStore: m, afterPage: func([]string) { h.hold(x, key) }}
				}
				for range 2 {
					if e := x.s.CollectGarbage(syncCtx); e != nil {
						t.Fatal(e)
					}
				}
				if slices.Contains(x.blobs.take(), key) || !x.stored(key) {
					t.Fatal("a held blob was deleted")
				}
				h.release(x, key)
				if e := x.s.CollectGarbage(syncCtx); e != nil {
					t.Fatal(e)
				}
				if x.stored(key) {
					t.Fatal("a released blob was not collected")
				}
				x.wantCharged(0)
			})
		}
	}
	t.Run("a publication that began after the confirmation", func(t *testing.T) {
		_, m := testServer(t)
		x := gcFixtureFor(t, m, n)
		first, second := gcKey(x.f, 0), gcKey(x.f, 1)
		x.blobs.onDelete = func(key string) error {
			if key == first {
				holds["a publication here"].hold(x, first) // its own charge must stay
				holds["a publication here"].hold(x, second)
			}
			return nil
		}
		if e := x.s.CollectGarbage(syncCtx); e != nil {
			t.Fatal(e)
		}
		if slices.Contains(x.blobs.take(), second) || !x.stored(second) {
			t.Fatal("a blob being published was deleted")
		}
		x.wantCharged(2)
	})
}

// The confirmation reads what is committed and waits for no writer, so a drain
// takes the folder's lock only to record what it deleted.
func TestConfirmationReadsCommittedRowsWithoutALock(t *testing.T) {
	const n = 10
	a, b := openMetaPair(t)
	x := gcFixtureFor(t, a, n)
	other, _ := folderFor(t, x.c, Limits{})
	var keys []string
	for i := range n {
		keys = append(keys, gcKey(x.f, i))
	}
	want := func(when string, held ...int) {
		t.Helper()
		ctx, cancel := context.WithTimeout(syncCtx, 3*time.Second)
		defer cancel()
		for _, store := range []testStore{a, b} {
			got, e := store.unreferencedGarbage(ctx, x.f.ID, keys)
			if e != nil || len(got) != n-len(held) {
				t.Fatalf("%s: %d collectable, %v", when, len(got), e)
			}
			for _, i := range held {
				if _, ok := got[keys[i]]; ok {
					t.Fatalf("%s: %d is collectable", when, i)
				}
			}
		}
	}
	row := func(folder string, i int, blob string, deleted bool) Row {
		return Row{FolderID: folder, PathID: fmt.Sprintf("%064x", i), BlobID: blob, Deleted: deleted}
	}
	if e := b.Transaction(syncCtx, func(v *Metadata) error {
		v.Tickets[keys[1][33:]] = Ticket{ID: keys[1][33:], FolderID: x.f.ID, BlobID: keys[1][33:], PathID: fmt.Sprintf("%064x", 1), Principal: owner}
		for _, r := range []Row{
			row(x.f.ID, 2, keys[2][33:], false),
			row(x.f.ID, 3, keys[3][33:], true),    // a tombstone holds nothing
			row(other.ID, 4, keys[4][33:], false), // nor does another folder
		} {
			v.Files[r.FolderID][r.PathID] = r
		}
		want("while a writer holds the folder")
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	want("once committed", 1, 2)
	// Only the keys' own range is read, and no more rows than keys.
	got, e := a.unreferencedGarbage(syncCtx, x.f.ID, keys[4:7])
	if e != nil || len(got) != 3 {
		t.Fatal(len(got), e)
	}
	if got, e = a.unreferencedGarbage(syncCtx, other.ID, keys); e != nil || len(got) != 0 {
		t.Fatal(len(got), e)
	}
}

// A batch that can't be confirmed deletes nothing. Even one that uses up its
// pass every time holds up no other: the next pass starts past it.
func TestBatchThatCannotBeConfirmedIsNotTriedFirstAgain(t *testing.T) {
	_, m := testServer(t)
	n := m.garbageBatch() + 72
	x := gcFixtureFor(t, m, n)
	first := gcKey(x.f, 0)
	x.s.Meta = &gcPages{testStore: m, confirmFail: func(keys []string) error {
		if !slices.Contains(keys, first) {
			return nil
		}
		x.phase.end()
		return errors.New("the read failed")
	}}
	if e := x.s.CollectGarbage(syncCtx); e == nil {
		t.Fatal("a pass that did nothing reported nothing")
	}
	x.blobs.take()
	_ = x.s.CollectGarbage(syncCtx)
	did := x.blobs.take()
	if batch := m.garbageBatch(); len(did) != n-batch || did[0] != gcKey(x.f, batch) || !x.stored(first) {
		t.Fatalf("%d deletes, from %v", len(did), did[:min(1, len(did))])
	}
	x.wantCharged(m.garbageBatch())
}

func TestTwoAuthoritiesCollect(t *testing.T) {
	const n = 200
	a, b := openMetaPair(t)
	x := gcFixtureFor(t, a, n)
	other := x.server(b)
	nested := 0
	x.blobs.onDelete = func(string) error {
		x.blobs.mu.Lock()
		nested++
		first := nested == 1
		x.blobs.mu.Unlock()
		if first {
			return other.CollectGarbage(syncCtx) // while the first is mid-page
		}
		return nil
	}
	if e := x.s.CollectGarbage(syncCtx); e != nil {
		t.Fatal(e)
	}
	if did := x.blobs.take(); postgresMode() && len(did) != n {
		t.Fatalf("%d deletes: the lease did not keep the second authority out", len(did))
	}
	if e := other.CollectGarbage(syncCtx); e != nil {
		t.Fatal(e)
	}
	x.wantCharged(0)
	for i := range n {
		if x.stored(gcKey(x.f, i)) {
			t.Fatal("blob left", i)
		}
	}
	// An upload the other authority is still writing is left alone.
	pid, _ := PathID(x.k, x.f.ID, "up")
	tk, e := other.Client(owner).Reserve(syncCtx, x.f.ID, UploadRequest{PathID: pid, SealedSize: 1})
	if e != nil {
		t.Fatal(e)
	}
	x.edit(func(v *Metadata) {
		w := v.Tickets[tk.ID]
		w.Writing, w.Writer, w.Lease = true, other.writerID, time.Now().Add(time.Hour)
		w.Expires = time.Now().Add(-time.Hour)
		v.Tickets[tk.ID] = w
	})
	if e := x.s.CollectGarbage(syncCtx); e != nil {
		t.Fatal(e)
	}
	x.edit(func(v *Metadata) {
		if _, ok := v.Tickets[tk.ID]; !ok {
			t.Error("another authority's upload was retired")
		}
	})
}

func TestRestartMidwayCollects(t *testing.T) {
	const n = 300
	_, m := testServer(t)
	x := gcFixtureFor(t, m, n)
	ctx, cancel := context.WithCancel(syncCtx)
	count := 0
	x.blobs.onDelete = func(string) error {
		if count++; count == 100 {
			cancel() // the process is stopping: the last page's drop is lost
		}
		return nil
	}
	if e := x.s.CollectGarbage(ctx); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	x.blobs.onDelete = nil
	gone := 0
	for i := range n {
		if !x.stored(gcKey(x.f, i)) {
			gone++
		}
	}
	f, e := x.c.GetFolder(syncCtx, x.f.ID)
	if e != nil || gone != 100 || f.Usage.GarbageRows <= int64(n-gone) {
		t.Fatal("control: some deleted blobs should still be charged", gone, f.Usage.GarbageRows, e)
	}
	if e := x.server(m).CollectGarbage(syncCtx); e != nil {
		t.Fatal(e)
	}
	x.wantCharged(0)
}

type httpStatus int

func (s httpStatus) Error() string       { return fmt.Sprint("status ", int(s)) }
func (s httpStatus) HTTPStatusCode() int { return int(s) }

func TestFailedDeletesKeepTheirCharge(t *testing.T) {
	const n = 100
	for name, v := range map[string]struct {
		e     error
		stops bool
	}{
		"one blob":    {errors.New("broken"), false},
		"refused":     {httpStatus(403), false},
		"rate limit":  {fmt.Errorf("delete: %w", httpStatus(429)), true},
		"unavailable": {httpStatus(503), true},
		"timed out":   {fmt.Errorf("delete: %w", context.DeadlineExceeded), true},
	} {
		t.Run(name, func(t *testing.T) {
			_, m := testServer(t)
			x := gcFixtureFor(t, m, n)
			row := put(t, x.c, x.f, x.k, "tombstone", 0, []byte("x"))
			if _, e := x.c.Commit(syncCtx, x.f.ID, []Mutation{{PathID: row.PathID, BaseVersion: row.Version, Deleted: true}}); e != nil {
				t.Fatal(e)
			}
			bad := gcKey(x.f, 10)
			x.blobs.onDelete = func(key string) error {
				if key == bad {
					return v.e
				}
				return nil
			}
			if e := x.s.CollectGarbage(syncCtx); !errors.Is(e, v.e) {
				t.Fatal(e)
			}
			f, e := x.c.GetFolder(syncCtx, x.f.ID)
			if e != nil {
				t.Fatal(e)
			}
			did := x.blobs.take()
			if v.stops {
				if len(did) != 11 || f.Usage.GarbageRows != n-10 || !x.stored(x.f.ID+"/"+row.BlobID) {
					t.Fatalf("%d deletes, %d still charged", len(did), f.Usage.GarbageRows)
				}
			} else if len(did) != n+1 || f.Usage.GarbageRows != 1 {
				t.Fatalf("%d deletes, %d still charged", len(did), f.Usage.GarbageRows)
			}
			if !x.stored(bad) {
				t.Fatal("control: the blob is gone")
			}
			x.blobs.onDelete = nil
			if e := x.s.CollectGarbage(syncCtx); e != nil {
				t.Fatal(e)
			}
			if f, e = x.c.GetFolder(syncCtx, x.f.ID); e != nil || f.Usage.GarbageRows != 0 || x.stored(bad) || x.stored(x.f.ID+"/"+row.BlobID) {
				t.Fatal("the next pass did not finish", f.Usage, e)
			}
		})
	}
}

func TestTombstonesAndTicketsResumeAfterTimingOut(t *testing.T) {
	const n = 300
	_, m := testServer(t)
	x := gcFixtureFor(t, m, 0)
	x.edit(func(v *Metadata) {
		for i := range n {
			id := fmt.Sprintf("%032x", i)
			v.Tickets[id] = Ticket{ID: id, FolderID: x.f.ID, BlobID: id, PathID: fmt.Sprintf("%064x", i), Principal: owner, Expires: time.Now().Add(-time.Hour)}
			pid := fmt.Sprintf("%064x", i)
			v.Files[x.f.ID][pid] = Row{FolderID: x.f.ID, PathID: pid, Deleted: true, DeletedAt: time.Now().UnixNano(), BlobID: fmt.Sprintf("%032x", 1<<40+i)}
		}
	})
	seen, attempts := map[string]bool{}, 0
	pass := 0
	for ; ; pass++ {
		if pass == 20 {
			t.Fatal("the tombstones never drained")
		}
		x.endAfter(70)
		if e := x.s.CollectGarbage(syncCtx); e != nil {
			t.Fatal(e)
		}
		did := x.blobs.take()
		attempts += len(did)
		for _, key := range did {
			seen[key] = true
		}
		if len(did) == 0 {
			break
		}
	}
	// Only the delete in flight as a phase ends may be repeated.
	if len(seen) != n || attempts > n+pass {
		t.Fatalf("%d blobs in %d attempts over %d passes", len(seen), attempts, pass)
	}
	x.edit(func(v *Metadata) {
		if len(v.Tickets) != 0 {
			t.Errorf("%d tickets left", len(v.Tickets))
		}
	})
}

// A retired upload's blob is reachable by the same pass, and one whose stream
// is still open is not.
func TestExpiredTicketIsCollectedInOnePass(t *testing.T) {
	s, _ := testServer(t)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	pid, _ := PathID(k, f.ID, "a")
	data := sealedOf(t, k, f, pid)
	tk, e := c.Reserve(syncCtx, f.ID, UploadRequest{PathID: pid, SealedSize: int64(len(data))})
	if e != nil {
		t.Fatal(e)
	}
	if e = c.Upload(syncCtx, f.ID, tk, bytes.NewReader(data)); e != nil {
		t.Fatal(e)
	}
	s.Now = func() time.Time { return tk.Expires.Add(time.Second) }
	if e = s.CollectGarbage(syncCtx); e != nil {
		t.Fatal(e)
	}
	if got, e := c.GetFolder(syncCtx, f.ID); e != nil || got.Usage != (Usage{}) {
		t.Fatal(got.Usage, e)
	}
}
func sealedOf(t *testing.T, k FolderKey, f Folder, pid string) []byte {
	t.Helper()
	var b bytes.Buffer
	if e := SealContent(&b, strings.NewReader("x"), k, f.ID, strings.Repeat("0", 32), pid); e != nil {
		t.Fatal(e)
	}
	return b.Bytes()
}
