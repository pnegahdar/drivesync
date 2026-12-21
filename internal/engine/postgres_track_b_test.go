package engine

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pnegahdar/drivesync/internal/embedpg"
)

type statementCounter struct {
	roundTrips atomic.Int64
	count      atomic.Int64
	selected   atomic.Int64
}

func (c *statementCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	c.roundTrips.Add(1)
	switch strings.ToLower(q.SQL) {
	case "begin", "commit", "rollback", "begin isolation level read committed", "begin isolation level repeatable read read only":
	default:
		c.count.Add(1)
	}
	return ctx
}

func (c *statementCounter) TraceQueryEnd(_ context.Context, _ *pgx.Conn, d pgx.TraceQueryEndData) {
	if d.CommandTag.Select() {
		c.selected.Add(d.CommandTag.RowsAffected())
	}
}

func awaitPostgresListener(t *testing.T, pg *PostgresMetaStore) {
	t.Helper()
	ctx, cancel := context.WithTimeout(syncCtx, 5*time.Second)
	defer cancel()
	for {
		var listening bool
		err := pg.db.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE query=$1 AND state='idle')", "LISTEN "+pg.channel).Scan(&listening)
		if err != nil {
			t.Fatal(err)
		}
		if listening {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// drainPostgresWakes gives setup commits a chance to reach LISTEN before
// starting a test that counts queries caused by subsequent notifications.
func drainPostgresWakes(t *testing.T, meta testStore) {
	t.Helper()
	pg, ok := meta.(*PostgresMetaStore)
	if !ok {
		return
	}
	awaitPostgresListener(t, pg)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	sentinel := randomID()
	sub := &multiWait{wake: make(chan struct{}, 1)}
	release, err := pg.wakes.acquireFolders(owner, []FolderWait{{Folder: sentinel}}, sub)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	for {
		if _, err := pg.db.ExecContext(ctx, "SELECT pg_notify($1, $2)", pg.channel, sentinel); err != nil {
			t.Fatal(err)
		}
		select {
		case <-sub.wake:
			ids := sub.take()
			if _, seen := ids[sentinel]; seen {
				return
			}
		case <-ctx.Done():
			t.Fatal("Postgres listener did not drain setup notifications")
		}
	}
}

func smallPostgresPool(t *testing.T) (*PostgresMetaStore, *statementCounter) {
	t.Helper()
	reviewSkip(t)
	shared := embedpg.SharedDB(t)
	conn, err := shared.Conn(syncCtx)
	if err != nil {
		t.Fatal(err)
	}
	tracer := &statementCounter{}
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
	schema := embedpg.NewSchema()
	t.Cleanup(func() { embedpg.DropSchema(shared, schema) })
	pg, err := OpenPostgresMetaStore(syncCtx, db, schema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pg.Close() })
	awaitPostgresListener(t, pg)
	return pg, tracer
}

func seedPostgresFileRows(t *testing.T, pg *PostgresMetaStore, folder string, n int, row func(int) Row) {
	t.Helper()
	tx, err := pg.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for i := range n {
		v := row(i)
		v.FolderID, v.PathID = folder, fmt.Sprintf("%064x", i)
		data, e := json.Marshal(v)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = tx.Exec("INSERT INTO "+pg.tbl("files")+"(folder,path,version,blob,deleted,deleted_at,data) VALUES($1,$2,$3,$4,$5,$6,$7)", folder, v.PathID, int64(v.Version), v.BlobID, v.Deleted, v.DeletedAt, data); e != nil {
			t.Fatal(e)
		}
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestPostgresChangesHoldsOneConnection(t *testing.T) {
	pg, _ := smallPostgresPool(t)
	s := NewServer(pg, NewMemoryBlobStore())
	f, _ := folderFor(t, s.Client(owner), Limits{})
	seedPostgresFileRows(t, pg, f.ID, 600, func(int) Row { return Row{Version: 1} })
	barrier := make(chan struct{}, 2)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	pg.changesRowsRead = func() { barrier <- struct{}{}; <-release }
	ctx, cancel := context.WithTimeout(syncCtx, 5*time.Second)
	defer cancel()
	results := make(chan error, 2)
	for range 2 {
		go func() {
			page, err := pg.changesPage(ctx, owner, f.ID, 0, 0, "")
			if err == nil && (len(page.Rows) != 512 || page.Next == "") {
				err = fmt.Errorf("page length %d, next %q", len(page.Rows), page.Next)
			}
			results <- err
		}()
	}
	for range 2 {
		select {
		case <-barrier:
		case err := <-results:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	unblock()
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
}

func TestPostgresReadersOnSmallPool(t *testing.T) {
	pg, _ := smallPostgresPool(t)
	s := NewServer(pg, NewMemoryBlobStore())
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	row := put(t, c, f, k, "file", 0, []byte("existing blob"))
	ctx, cancel := context.WithTimeout(syncCtx, 5*time.Second)
	defer cancel()
	failures := make(chan error, 8)
	for i := range 8 {
		go func() {
			for j := range 24 {
				var err error
				switch (i + j) % 5 {
				case 0:
					_, err = c.Changes(ctx, f.ID, 0)
				case 1:
					_, err = c.ListFolders(ctx)
				case 2:
					_, err = c.GetFolder(ctx, f.ID)
				case 3:
					_, err = c.DownloadURLs(ctx, f.ID, []string{row.BlobID})
				case 4:
					_, err = s.WaitMany(ctx, owner, []FolderWait{{Folder: f.ID}})
				}
				if err != nil {
					failures <- err
					return
				}
			}
			failures <- nil
		}()
	}
	for range 8 {
		if err := <-failures; err != nil {
			t.Error(err)
		}
	}
}

func TestPostgresTransferStatementBudgets(t *testing.T) {
	pg, statements := smallPostgresPool(t)
	s := NewServer(pg, NewMemoryBlobStore())
	c := s.Client(owner)
	f, _ := folderFor(t, c, Limits{})
	body := make([]byte, 5<<20)
	ticket, err := c.Reserve(syncCtx, f.ID, UploadRequest{PathID: strings.Repeat("b", 64), SealedSize: int64(len(body))})
	if err != nil {
		t.Fatal(err)
	}
	statements.count.Store(0)
	if err := c.Upload(syncCtx, f.ID, ticket, bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	if n := statements.count.Load(); n > 10 || n < 2 {
		t.Fatalf("5 MiB upload executed %d queries", n)
	} else {
		t.Logf("5 MiB upload executed %d queries", n)
	}
	blobs := make([]string, 256)
	seedPostgresFileRows(t, pg, f.ID, len(blobs), func(i int) Row {
		blobs[i] = fmt.Sprintf("%032x", i)
		return Row{BlobID: blobs[i], Version: 1}
	})
	statements.roundTrips.Store(0)
	urls, err := c.DownloadURLs(syncCtx, f.ID, blobs)
	if err != nil || len(urls) != len(blobs) {
		t.Fatal(len(urls), err)
	}
	if n := statements.roundTrips.Load(); n != 1 {
		t.Fatalf("256-blob DownloadURLs executed %d queries", n)
	} else {
		t.Logf("256-blob DownloadURLs executed %d queries", n)
	}
}

func TestPostgresMaintenanceUsesPartialIndexes(t *testing.T) {
	pg, statements := smallPostgresPool(t)
	s := NewServer(pg, NewMemoryBlobStore())
	f, _ := folderFor(t, s.Client(owner), Limits{})
	now := time.Now().UnixNano()
	seedPostgresFileRows(t, pg, f.ID, 10001, func(i int) Row {
		r := Row{Deleted: true, DeletedAt: now, Version: 1}
		if i == 10000 {
			r.BlobID = randomID()
		}
		return r
	})
	if _, err := pg.db.Exec("ANALYZE " + pg.tbl("files")); err != nil {
		t.Fatal(err)
	}
	pages := pg.pages()
	query := pages.query
	var wanted string
	pages.query = func(ctx context.Context, q string, args ...any) (*sql.Rows, func(), error) {
		rows, done, err := query(ctx, "EXPLAIN (ANALYZE, COSTS OFF) "+q, args...)
		if err != nil {
			return nil, nil, err
		}
		var plan strings.Builder
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				rows.Close()
				done()
				return nil, nil, err
			}
			fmt.Fprintln(&plan, line)
		}
		rows.Close()
		done()
		if !strings.Contains(plan.String(), wanted) || strings.Contains(plan.String(), "Rows Removed by Filter") {
			t.Errorf("wanted %s without filtering unrelated rows\n%s", wanted, plan.String())
		}
		return query(ctx, q, args...)
	}
	wanted = "folders_deleted"
	if _, err := pages.deletedFolders(syncCtx, "", "", 128); err != nil {
		t.Fatal(err)
	}
	wanted = "files_tb"
	items, err := pages.tombstones(syncCtx, tombstoneKey{}, tombstoneKey{}, 0, 128)
	if err != nil || len(items) != 1 {
		t.Fatal(len(items), err)
	}
	wanted = "files_tz"
	items, err = pages.tombstones(syncCtx, tombstoneKey{}, tombstoneKey{}, now+1, 128)
	if err != nil || len(items) != 128 {
		t.Fatal(len(items), err)
	}
	statements.selected.Store(0)
	if err := s.CollectGarbage(syncCtx); err != nil {
		t.Fatal(err)
	}
	if n := statements.selected.Load(); n >= 200 || n == 0 {
		t.Fatalf("garbage collection read %d rows", n)
	} else {
		t.Logf("garbage collection read %d rows with 10,000 already-collected tombstones", n)
	}

}

func TestCreationChallengeSurvivesAuthorityAndStoreRestart(t *testing.T) {
	var open func() testStore
	if postgresMode() {
		db, schema := embedpg.SharedDB(t), embedpg.NewSchema()
		t.Cleanup(func() { embedpg.DropSchema(db, schema) })
		open = func() testStore {
			s, err := OpenPostgresMetaStore(syncCtx, db, schema)
			if err != nil {
				t.Fatal(err)
			}
			return s
		}
	} else {
		path := t.TempDir() + "/meta.sqlite"
		open = func() testStore {
			s, err := OpenSQLiteMetaStore(path)
			if err != nil {
				t.Fatal(err)
			}
			return s
		}
	}
	blobs := NewMemoryBlobStore()
	a := open()
	defer a.Close()
	b := open()
	ca := clients(t, NewServer(a, blobs), true)(owner)
	cb := clients(t, NewServer(b, blobs), true)(owner)
	create := func(dest Client, name string, challenge FolderChallenge) {
		t.Helper()
		f, err := dest.CreateFolder(syncCtx, FolderSpec{Name: name, ID: challenge.ID, CreationProof: challenge.Proof, KeyCheck: KeyCheck(NewFolderKey(), challenge.ID)})
		if err != nil || f.ID != challenge.ID {
			t.Fatal(f.ID, err)
		}
	}
	first, err := ca.PrepareFolder(syncCtx)
	if err != nil {
		t.Fatal(err)
	}
	create(cb, "created on B", first)
	second, err := cb.PrepareFolder(syncCtx)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	restart := open()
	defer restart.Close()
	after := NewServer(restart, blobs).Client(owner)
	if _, err := after.GetFolder(syncCtx, first.ID); err != nil {
		t.Fatal(err)
	}
	create(after, "created after restart", second)
}

func TestPostgresTicketPathLoadsLegacyTickets(t *testing.T) {
	pg, _ := smallPostgresPool(t)
	s := NewServer(pg, NewMemoryBlobStore())
	c := s.Client(owner)
	f, _ := folderFor(t, c, Limits{})
	first := UploadRequest{PathID: strings.Repeat("a", 64), SealedSize: 1}
	ticket, err := c.Reserve(syncCtx, f.ID, first)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Reserve(syncCtx, f.ID, UploadRequest{PathID: strings.Repeat("b", 64), SealedSize: 1}); err != nil {
		t.Fatal(err)
	}
	var path string
	if err := pg.db.QueryRow("SELECT path FROM "+pg.tbl("tickets")+" WHERE id=$1", ticket.ID).Scan(&path); err != nil || path != ticket.PathID {
		t.Fatal(path, err)
	}
	if _, err := pg.db.Exec("UPDATE " + pg.tbl("tickets") + " SET path=''"); err != nil {
		t.Fatal(err)
	}
	scope := Scope{Folder: f.ID, Principal: owner, ReadOnly: true, NoFiles: true, TicketPaths: []string{ticket.PathID}, Garbage: []string{}}
	if err := pg.Transaction(context.WithValue(syncCtx, scopeKey{}, scope), func(m *Metadata) error {
		if len(m.Tickets) != 1 || m.Tickets[ticket.ID].PathID != ticket.PathID {
			t.Fatalf("loaded tickets %+v", m.Tickets)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestPostgresConcurrentStartupRepairsInvalidIndex(t *testing.T) {
	reviewSkip(t)
	db, schema := embedpg.SharedDB(t), embedpg.NewSchema()
	t.Cleanup(func() { embedpg.DropSchema(db, schema) })
	original, err := OpenPostgresMetaStore(syncCtx, db, schema)
	if err != nil {
		t.Fatal(err)
	}
	defer original.Close()
	c := NewServer(original, NewMemoryBlobStore()).Client(owner)
	for range 2 {
		folderFor(t, c, Limits{})
	}
	if _, err := db.Exec("DELETE FROM " + original.tbl("settings") + " WHERE id='schema'"); err != nil {
		t.Fatal(err)
	}
	index := original.tbl("folders_deleted")
	if _, err := db.Exec("DROP INDEX " + index); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE UNIQUE INDEX CONCURRENTLY folders_deleted ON " + original.tbl("folders") + "(live)"); err == nil {
		t.Fatal("expected failed concurrent build to leave an invalid index")
	}
	ctx, cancel := context.WithTimeout(syncCtx, 10*time.Second)
	defer cancel()
	type result struct {
		key FolderKey
		err error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			s, err := OpenPostgresMetaStore(ctx, db, schema)
			if err != nil {
				results <- result{err: err}
				return
			}
			key := s.creationKey()
			s.Close()
			results <- result{key: key}
		}()
	}
	for range 2 {
		got := <-results
		if got.err != nil {
			t.Error(got.err)
		} else if got.key != original.creationKey() {
			t.Error("creation key changed during startup")
		}
	}
	var valid bool
	if err := db.QueryRow("SELECT indisvalid FROM pg_index WHERE indexrelid=$1::regclass", index).Scan(&valid); err != nil || !valid {
		t.Fatal(valid, err)
	}
}

func TestPostgresRoundTripBudgets(t *testing.T) {
	pg, counter := smallPostgresPool(t)
	blobs := newUploadURLStore(t, NewMemoryBlobStore())
	s := NewServer(pg, blobs)
	c := s.Client(owner)
	f, key := folderFor(t, c, Limits{})
	var ticket Ticket
	check := func(name string, limit int64, fn func() error) {
		t.Helper()
		before := counter.roundTrips.Load()
		if err := fn(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		n := counter.roundTrips.Load() - before
		t.Logf("%s: %d round trips", name, n)
		if n > limit {
			t.Errorf("%s exceeded its %d round-trip budget", name, limit)
		}
	}
	check("GetFolder", 1, func() error { _, err := c.GetFolder(syncCtx, f.ID); return err })
	body := []byte("stored bytes")
	path, err := PathID(key, f.ID, "file")
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := SealMetadata(key, f.ID, path, FileMetadata{Path: "file"})
	if err != nil {
		t.Fatal(err)
	}
	check("Reserve", 13, func() (err error) {
		ticket, err = c.Reserve(syncCtx, f.ID, UploadRequest{PathID: path, SealedSize: int64(len(body)), MetadataBytes: int64(len(metadata))})
		return err
	})
	check("UploadURL", 7, func() error { _, err := c.UploadURL(syncCtx, f.ID, ticket); return err })
	if _, err := blobs.BlobStore.Put(syncCtx, f.ID, ticket.BlobID, bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	check("UploadDone", 7, func() error { return c.UploadDone(syncCtx, f.ID, ticket) })
	mut := []Mutation{{PathID: path, TicketID: ticket.ID, Metadata: metadata}}
	check("commitSizes", 6, func() error { _, err := s.commitSizes(syncCtx, owner, f.ID, mut); return err })
	check("Commit", 15, func() error { _, err := c.Commit(syncCtx, f.ID, mut); return err })
}

func TestPostgresTicketTransitionsBypassLegacyOwnerLock(t *testing.T) {
	pg, _ := smallPostgresPool(t)
	pg.db.SetMaxOpenConns(5)
	blobs := newUploadURLStore(t, NewMemoryBlobStore())
	s := NewServer(pg, blobs)
	now := time.Now()
	s.Now = func() time.Time { return now }
	c := s.Client(owner)
	f, _ := folderFor(t, c, Limits{})
	other, _ := folderFor(t, c, Limits{})
	request := UploadRequest{PathID: strings.Repeat("a", 64), SealedSize: 1}
	ticket, err := c.Reserve(syncCtx, f.ID, request)
	if err != nil {
		t.Fatal(err)
	}
	renewing, err := c.Reserve(syncCtx, other.ID, request)
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(3 * time.Minute)
	// Same class and identity as v0.5.7, on a different pooled session.
	lock := holdFolderLock(t, pg.db, pg.schema, 2, principalKey(owner))
	defer lock.Rollback()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	u, err := c.UploadURL(ctx, f.ID, ticket)
	if err != nil || u.URL == "" {
		t.Fatalf("UploadURL: %+v %v", u, err)
	}
	if _, err := blobs.BlobStore.Put(ctx, f.ID, ticket.BlobID, strings.NewReader("x")); err != nil {
		t.Fatal(err)
	}
	if err := c.UploadDone(ctx, f.ID, ticket); err != nil {
		t.Fatal(err)
	}
	if err := s.renew(ctx, owner, other.ID, renewing.ID); err != nil {
		t.Fatal(err)
	}
	current, err := s.ticket(ctx, owner, other.ID, renewing.ID)
	if err != nil || !current.Expires.After(renewing.Expires) {
		t.Fatalf("renew: %v %v", current.Expires, err)
	}
	waiting := make(chan error, 1)
	go func() {
		_, err := c.Reserve(ctx, f.ID, UploadRequest{PathID: strings.Repeat("b", 64), SealedSize: 1})
		waiting <- err
	}()
	var blocked bool
	for !blocked && ctx.Err() == nil {
		err := pg.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_locks
WHERE locktype='advisory' AND classid=2 AND objid=hashtext($1)::oid AND NOT granted)`, advisoryIdentity(pg.schema, principalKey(owner))).Scan(&blocked)
		if err != nil {
			t.Fatal(err)
		}
		if !blocked {
			select {
			case err := <-waiting:
				t.Fatalf("Reserve finished under the legacy lock: %v", err)
			case <-time.After(5 * time.Millisecond):
			}
		}
	}
	if !blocked {
		t.Fatal("Reserve did not wait for the legacy owner lock")
	}
	if err := lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := <-waiting; err != nil {
		t.Fatal(err)
	}
}

func TestPostgresChangesCursorUsesTupleIndexCondition(t *testing.T) {
	pg, _ := smallPostgresPool(t)
	f, _ := folderFor(t, NewServer(pg, NewMemoryBlobStore()).Client(owner), Limits{})
	seedPostgresFileRows(t, pg, f.ID, 10000, func(int) Row { return Row{Version: 7} })
	if _, err := pg.db.Exec("ANALYZE " + pg.tbl("files")); err != nil {
		t.Fatal(err)
	}
	tx, err := pg.readTx(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(t.Context(), "EXPLAIN (ANALYZE, COSTS OFF) "+pg.incrementalChangesSQL(), f.ID, 5, 7, 7, fmt.Sprintf("%064x", 9000))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var condition bool
	var plan strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintln(&plan, line)
		if strings.Contains(line, "Index Cond:") && strings.Contains(line, "ROW(") && strings.Contains(line, " > ") {
			condition = true
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if got := plan.String(); !condition || !strings.Contains(got, "files_v") || strings.Contains(got, "Filter:") {
		t.Fatalf("cursor was not an index condition:\n%s", got)
	}
}

func TestPostgresGarbageBatchRoundTripBudget(t *testing.T) {
	pg, counter := smallPostgresPool(t)
	f, _ := folderFor(t, NewServer(pg, NewMemoryBlobStore()).Client(owner), Limits{})
	var ids []string
	for range 256 {
		ids = append(ids, f.ID+"/"+randomID())
	}
	if err := pg.Transaction(maintenanceScope(t.Context(), f.ID, []string{}, []string{}, ids), func(m *Metadata) error {
		for _, id := range ids {
			m.Garbage[id] = Garbage{FolderID: f.ID, BlobID: id[33:], Owner: owner, Size: 100}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	before := counter.roundTrips.Load()
	if err := pg.deleteGarbageBatch(t.Context(), f.ID, ids, nil); err != nil {
		t.Fatal(err)
	}
	if n := counter.roundTrips.Load() - before; n > 8 {
		t.Fatalf("garbage batch used %d round trips", n)
	} else {
		t.Logf("256 garbage rows settled in %d round trips", n)
	}
}
