package engine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pnegahdar/drivesync/internal/embedpg"
)

type sqlKindCounter struct {
	selects atomic.Int64
	total   atomic.Int64
}

func (c *sqlKindCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	trimmed := strings.TrimSpace(strings.ToLower(q.SQL))
	switch trimmed {
	case "begin", "commit", "rollback", "begin isolation level read committed", "begin isolation level repeatable read read only":
	default:
		c.total.Add(1)
		if strings.HasPrefix(trimmed, "select ") {
			c.selects.Add(1)
		}
	}
	return ctx
}

func (c *sqlKindCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func tracedPostgresPool(t *testing.T, schema string) (*PostgresMetaStore, *sqlKindCounter) {
	t.Helper()
	shared := embedpg.SharedDB(t)
	conn, err := shared.Conn(syncCtx)
	if err != nil {
		t.Fatal(err)
	}
	tracer := &sqlKindCounter{}
	var db *sql.DB
	err = conn.Raw(func(dc any) error {
		cfg := dc.(*stdlib.Conn).Conn().Config().Copy()
		cfg.Tracer, cfg.OnNotification = tracer, nil
		db = stdlib.OpenDB(*cfg)
		return nil
	})
	conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(3)
	t.Cleanup(func() { db.Close() })
	pg, err := OpenPostgresMetaStore(syncCtx, db, schema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pg.Close() })
	awaitPostgresListener(t, pg)
	return pg, tracer
}

func TestWaitAnswersFromPayload(t *testing.T) {
	peer := Principal{Tenant: "peer", Subject: "reader"}
	if postgresMode() {
		shared := embedpg.SharedDB(t)
		schema := embedpg.NewSchema()
		t.Cleanup(func() { embedpg.DropSchema(shared, schema) })

		pg, tracer := tracedPostgresPool(t, schema)
		writerMeta, err := OpenPostgresMetaStore(syncCtx, shared, schema)
		if err != nil {
			t.Fatal(err)
		}
		defer writerMeta.Close()

		blobs := NewMemoryBlobStore()
		waiter := NewServer(pg, blobs)
		writer := NewServer(writerMeta, blobs)

		admin := writer.Client(owner)
		f, k := folderFor(t, admin, Limits{MaxTotalBytes: 1 << 20, MaxRows: 100, MaxFileBytes: 1 << 20})
		if err := admin.Grant(syncCtx, f.ID, peer, Reader); err != nil {
			t.Fatal(err)
		}
		drainPostgresWakes(t, pg)

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		entryRead := make(chan struct{}, 1)
		waiter.Meta = recordingWaitStore{MetaStore: pg, versions: func(ctx context.Context, p Principal, ids []string) (map[string]uint64, error) {
			versions, err := pg.folderVersions(ctx, p, ids)
			select {
			case entryRead <- struct{}{}:
			default:
			}
			return versions, err
		}}

		awaitSubscribed := func(after uint64) <-chan struct {
			out []FolderVersion
			err error
		} {
			t.Helper()
			res := make(chan struct {
				out []FolderVersion
				err error
			}, 1)
			go func() {
				out, err := waiter.WaitMany(ctx, peer, []FolderWait{{Folder: f.ID, After: after}})
				res <- struct {
					out []FolderVersion
					err error
				}{out, err}
			}()
			select {
			case <-entryRead:
			case <-ctx.Done():
				t.Fatal("wait did not complete its entry read:", ctx.Err())
			}
			tracer.total.Store(0)
			tracer.selects.Store(0)
			return res
		}

		firstWait := awaitSubscribed(0)
		row := put(t, admin, f, k, "payload.txt", 0, []byte("hello"))
		got := <-firstWait
		if got.err != nil || len(got.out) != 1 || got.out[0].Folder != f.ID || got.out[0].Version != row.Version || got.out[0].Error != nil {
			t.Fatalf("content wake: %+v, err=%v", got.out, got.err)
		}
		if n := tracer.total.Load(); n != 0 {
			t.Fatalf("wanted 0 DB statements on payload wake, got %d", n)
		}

		secondWait := awaitSubscribed(row.Version)
		if err := admin.Revoke(ctx, f.ID, peer); err != nil {
			t.Fatal(err)
		}
		revoked := <-secondWait
		if revoked.err != nil || len(revoked.out) != 1 || revoked.out[0].Folder != f.ID || !errors.Is(decodeError(revoked.out[0].Error), ErrDenied) {
			t.Fatalf("revoke wake: %+v, err=%v", revoked.out, revoked.err)
		}
		if n := tracer.selects.Load(); n != 1 {
			t.Fatalf("wanted 1 DB recheck on revoke wake, got %d", n)
		}
		return
	}

	s, meta := testServer(t)
	store := meta.(interface {
		folderVersions(context.Context, Principal, []string) (map[string]uint64, error)
	})
	var queries atomic.Int64
	entered := make(chan struct{}, 4)
	s.Meta = recordingWaitStore{MetaStore: meta, versions: func(ctx context.Context, p Principal, ids []string) (map[string]uint64, error) {
		queries.Add(1)
		out, err := store.folderVersions(ctx, p, ids)
		select {
		case entered <- struct{}{}:
		default:
		}
		return out, err
	}}
	admin := s.Client(owner)
	f, k := folderFor(t, admin, Limits{MaxTotalBytes: 1 << 20, MaxRows: 100, MaxFileBytes: 1 << 20})
	if err := admin.Grant(syncCtx, f.ID, peer, Reader); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	res := make(chan []FolderVersion, 1)
	go func() {
		out, err := s.WaitMany(ctx, peer, []FolderWait{{Folder: f.ID, After: 0}})
		if err != nil {
			t.Error(err)
		}
		res <- out
	}()
	<-entered
	queries.Store(0)
	row := put(t, admin, f, k, "payload.txt", 0, []byte("hello"))
	out := <-res
	if len(out) != 1 || out[0].Version != row.Version || queries.Load() != 0 {
		t.Fatalf("out=%+v queries=%d", out, queries.Load())
	}

	go func() {
		out, err := s.WaitMany(ctx, peer, []FolderWait{{Folder: f.ID, After: row.Version}})
		if err != nil {
			t.Error(err)
		}
		res <- out
	}()
	<-entered
	queries.Store(0)
	if err := admin.Revoke(ctx, f.ID, peer); err != nil {
		t.Fatal(err)
	}
	out = <-res
	if len(out) != 1 || !errors.Is(decodeError(out[0].Error), ErrDenied) || queries.Load() != 1 {
		t.Fatalf("out=%+v queries=%d", out, queries.Load())
	}
}

func TestIdleWaitDeadlineNoQuery(t *testing.T) {
	if postgresMode() {
		shared := embedpg.SharedDB(t)
		schema := embedpg.NewSchema()
		t.Cleanup(func() { embedpg.DropSchema(shared, schema) })
		pg, tracer := tracedPostgresPool(t, schema)
		s := NewServer(pg, NewMemoryBlobStore())
		f, _ := folderFor(t, s.Client(owner), Limits{})
		drainPostgresWakes(t, pg)

		runCase := func(bump bool) int64 {
			t.Helper()
			// Only start measuring once the entry query has actually returned.
			first := true
			s.Meta = recordingWaitStore{MetaStore: pg, versions: func(ctx context.Context, p Principal, ids []string) (map[string]uint64, error) {
				versions, err := pg.folderVersions(ctx, p, ids)
				if first {
					first = false
					tracer.total.Store(0)
					if bump {
						s.wakes.bumpGen()
					}
				}
				return versions, err
			}}
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			out, err := s.WaitMany(ctx, owner, []FolderWait{{Folder: f.ID}})
			if err != nil || len(out) != 0 || first {
				t.Fatalf("idle poll: %v, %v", out, err)
			}
			return tracer.total.Load()
		}

		if n := runCase(false); n != 0 {
			t.Fatalf("unchanged gen ran %d statements at deadline, want 0", n)
		}
		if n := runCase(true); n != 1 {
			t.Fatalf("bumped gen ran %d statements at deadline, want 1", n)
		}
		return
	}

	s, meta := testServer(t)
	f, _ := folderFor(t, s.Client(owner), Limits{})
	store := meta.(interface {
		folderVersions(context.Context, Principal, []string) (map[string]uint64, error)
	})
	var queries atomic.Int64
	entered := make(chan struct{}, 2)
	s.Meta = recordingWaitStore{MetaStore: meta, versions: func(ctx context.Context, p Principal, ids []string) (map[string]uint64, error) {
		queries.Add(1)
		out, err := store.folderVersions(ctx, p, ids)
		select {
		case entered <- struct{}{}:
		default:
		}
		return out, err
	}}

	runCase := func(bump bool) int64 {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		done := make(chan error, 1)
		go func() {
			out, err := s.WaitMany(ctx, owner, []FolderWait{{Folder: f.ID, After: 0}})
			if err == nil && len(out) != 0 {
				err = fmt.Errorf("unexpected changes: %+v", out)
			}
			done <- err
		}()
		<-entered
		queries.Store(0)
		if bump {
			s.wakes.bumpGen()
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		return queries.Load()
	}

	if n := runCase(false); n != 0 {
		t.Fatalf("unchanged gen ran %d queries at deadline, want 0", n)
	}
	if n := runCase(true); n != 1 {
		t.Fatalf("bumped gen ran %d queries at deadline, want 1", n)
	}
}

func TestListenReconnectWakesOnlyMoved(t *testing.T) {
	reviewSkip(t)
	shared := embedpg.SharedDB(t)
	schema := embedpg.NewSchema()
	t.Cleanup(func() { embedpg.DropSchema(shared, schema) })

	pg, tracer := tracedPostgresPool(t, schema)
	writerMeta, err := OpenPostgresMetaStore(syncCtx, shared, schema)
	if err != nil {
		t.Fatal(err)
	}
	defer writerMeta.Close()

	blobs := NewMemoryBlobStore()
	waiter := NewServer(pg, blobs)
	waiter.SetMaxWaitsPerPrincipal(2048)
	writer := NewServer(writerMeta, blobs)

	const totalFolders = 1000
	const movedIdx = 500
	ids := make([]string, totalFolders)
	versions := make([]uint64, totalFolders)
	movedKey := NewFolderKey()

	if err := writerMeta.Transaction(syncCtx, func(m *Metadata) error {
		for i := range totalFolders {
			id := fmt.Sprintf("%032x", i+1)
			v := uint64(i % 4)
			k := movedKey
			f := Folder{
				ID:       id,
				Owner:    owner,
				Name:     fmt.Sprintf("folder-%04d", i),
				Version:  v,
				KeyCheck: KeyCheck(k, id),
			}
			m.Folders[id] = FolderRecord{Folder: f, Grants: map[string]Role{}}
			m.Files[id] = map[string]Row{}
			ids[i] = id
			versions[i] = v
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	drainPostgresWakes(t, pg)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var entered atomic.Int32
	waiter.FolderAccess = func(_ context.Context, _ Principal, check []string) (map[string]bool, error) {
		allowed := make(map[string]bool, len(check))
		for _, id := range check {
			allowed[id] = true
		}
		entered.Add(1)
		return allowed, nil
	}

	type wokeEvent struct {
		idx int
		out []FolderVersion
		err error
	}
	woken := make(chan wokeEvent, totalFolders)
	for i := range totalFolders {
		idx := i
		go func() {
			out, err := waiter.WaitMany(ctx, owner, []FolderWait{{Folder: ids[idx], After: versions[idx]}})
			if ctx.Err() != nil {
				return
			}
			woken <- wokeEvent{idx: idx, out: out, err: err}
		}()
	}

	deadline := time.Now().Add(15 * time.Second)
	for entered.Load() < totalFolders || pg.db.Stats().InUse > 1 {
		if time.Now().After(deadline) {
			t.Fatalf("waiters did not settle: entered=%d inUse=%d", entered.Load(), pg.db.Stats().InUse)
		}
		time.Sleep(2 * time.Millisecond)
	}

	// Hold the two non-LISTEN pool connections and grab the third as soon as
	// LISTEN drops so the commit lands deterministically inside the LISTEN gap.
	holdCtx, releaseHold := context.WithTimeout(t.Context(), 10*time.Second)
	defer releaseHold()
	c1, err := pg.db.Conn(holdCtx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := pg.db.Conn(holdCtx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	c3Ch := make(chan *sql.Conn, 1)
	go func() {
		c3, err := pg.db.Conn(holdCtx)
		if err == nil {
			c3Ch <- c3
		}
	}()

	genBefore := pg.wakes.generation()
	if _, err := shared.Exec(`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query = $1`, "LISTEN "+pg.channel); err != nil {
		t.Fatal(err)
	}
	var c3 *sql.Conn
	select {
	case c3 = <-c3Ch:
	case <-holdCtx.Done():
		t.Fatal("LISTEN connection did not drop")
	}
	for pg.wakes.generation() == genBefore {
		time.Sleep(time.Millisecond)
	}

	movedFolder := Folder{ID: ids[movedIdx], Owner: owner, Version: versions[movedIdx]}
	row := put(t, writer.Client(owner), movedFolder, movedKey, "moved.txt", 0, []byte("during gap"))

	tracer.selects.Store(0)
	tracer.total.Store(0)
	c3.Close()
	c2.Close()
	c1.Close()

	select {
	case ev := <-woken:
		if ev.err != nil || ev.idx != movedIdx || len(ev.out) != 1 || ev.out[0].Folder != ids[movedIdx] || ev.out[0].Version != row.Version {
			t.Fatalf("unexpected wake event: %+v", ev)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("moved folder waiter did not wake after LISTEN reconnect")
	}

	time.Sleep(100 * time.Millisecond)
	select {
	case extra := <-woken:
		t.Fatalf("unchanged waiter woke on reconnect: %+v", extra)
	default:
	}
	if got := tracer.selects.Load(); got != 1 {
		t.Fatalf("wanted exactly 1 reconcile SELECT query, got %d (total=%d)", got, tracer.total.Load())
	}
}

func TestWaitHubNeverCancels(t *testing.T) {
	s, _ := testServer(t)
	admin := s.Client(owner)
	idleA, keyA := folderFor(t, admin, Limits{})
	idleB, keyB := folderFor(t, admin, Limits{})
	hot, keyHot := folderFor(t, admin, Limits{})

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	var canceled atomic.Int32
	flightStarted := make(chan int, 32)
	baseHandler := s.Handler(func(*http.Request) (Principal, error) { return owner, nil })
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/rpc" {
			select {
			case flightStarted <- 1:
			default:
			}
		}
		baseHandler.ServeHTTP(w, r)
		if ctx.Err() == nil && errors.Is(r.Context().Err(), context.Canceled) {
			canceled.Add(1)
		}
	}))
	defer host.Close()

	c := NewHTTPClient(host.URL, nil)

	waitAsync := func(id string, after uint64) <-chan waitResult {
		ch := make(chan waitResult, 1)
		go func() {
			v, err := c.Wait(ctx, id, after)
			ch <- waitResult{version: v, err: err}
		}()
		return ch
	}

	// Start idleA alone so a partial flight is active before idleB and hot join.
	resA := waitAsync(idleA.ID, 0)
	<-flightStarted
	time.Sleep(2 * waitGather)

	// Start idleB and hot together so they share a flight initially.
	resB := waitAsync(idleB.ID, 0)
	hotCursor := uint64(0)
	resHot := waitAsync(hot.ID, hotCursor)
	<-flightStarted
	time.Sleep(2 * waitGather)

	if n := canceled.Load(); n != 0 {
		t.Fatalf("joining folders canceled %d flights", n)
	}

	for step := range 10 {
		row := put(t, admin, hot, keyHot, fmt.Sprintf("file-%d", step), 0, []byte("hot"))
		select {
		case got := <-resHot:
			if got.err != nil || got.version != row.Version {
				t.Fatalf("step %d: hot wait=%+v, want version %d", step, got, row.Version)
			}
			hotCursor = got.version
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		select {
		case got := <-resA:
			t.Fatalf("step %d: idleA returned without a change: %+v", step, got)
		case got := <-resB:
			t.Fatalf("step %d: idleB returned without a change: %+v", step, got)
		default:
		}
		if step < 9 {
			resHot = waitAsync(hot.ID, hotCursor)
		}
	}

	if n := canceled.Load(); n != 0 {
		t.Fatalf("wait_many canceled %d times during hot churn", n)
	}

	rowA := put(t, admin, idleA, keyA, "a.txt", 0, []byte("a"))
	rowB := put(t, admin, idleB, keyB, "b.txt", 0, []byte("b"))
	if got := <-resA; got.err != nil || got.version != rowA.Version {
		t.Fatalf("idleA: %+v, want %d", got, rowA.Version)
	}
	if got := <-resB; got.err != nil || got.version != rowB.Version {
		t.Fatalf("idleB: %+v, want %d", got, rowB.Version)
	}
	if n := canceled.Load(); n != 0 {
		t.Fatalf("wait_many canceled %d times", n)
	}
}

func TestMultiWaitAuthWakeSticksOverContentWake(t *testing.T) {
	w := &multiWait{wake: make(chan struct{}, 1)}
	id := randomID()
	w.notify(id, 0)
	w.notify(id, 9)
	got := w.take()
	if v, ok := got[id]; !ok || v != 0 {
		t.Fatalf("auth wake overwritten by content version: %+v", got)
	}

	w.notify(id, 4)
	w.notify(id, 7)
	w.notify(id, 5)
	got = w.take()
	if got[id] != 7 {
		t.Fatalf("wanted max version 7, got %+v", got)
	}

	w.notify(id, 7)
	w.notify(id, 0)
	got = w.take()
	if v, ok := got[id]; !ok || v != 0 {
		t.Fatalf("auth wake did not override content version: %+v", got)
	}
}
