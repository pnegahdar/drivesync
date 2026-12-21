package engine

import (
	"context"
	"database/sql"
	"errors"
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

func TestCompactionKeepsVersion(t *testing.T) {
	s, _ := testServer(t)
	now := time.Unix(1_800_000_000, 0)
	s.Now = func() time.Time { return now }
	s.TombstoneTTL = time.Hour
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})

	keep := put(t, c, f, k, "keep.txt", 0, []byte("keep"))
	gone := put(t, c, f, k, "gone.txt", 0, []byte("gone"))
	del, e := c.Commit(syncCtx, f.ID, []Mutation{{PathID: gone.PathID, BaseVersion: gone.Version, Deleted: true}})
	if e != nil {
		t.Fatal(e)
	}
	wantVersion := del.Version
	if e = s.CollectGarbage(syncCtx); e != nil {
		t.Fatal(e)
	}

	if postgresMode() {
		// Allow any prior commit notifications from setup to drain first.
		time.Sleep(50 * time.Millisecond)
	}
	release, e := s.wakes.acquire(owner, f.ID)
	if e != nil {
		t.Fatal(e)
	}
	defer release()
	ch := s.wakes.channel(f.ID)

	now = now.Add(2 * time.Hour)
	if e = s.CompactTombstones(syncCtx); e != nil {
		t.Fatal(e)
	}
	if postgresMode() {
		time.Sleep(75 * time.Millisecond)
	}
	select {
	case <-ch:
		t.Fatal("compaction notified waiters")
	default:
	}

	got, e := c.GetFolder(syncCtx, f.ID)
	if e != nil {
		t.Fatal(e)
	}
	if got.Version != wantVersion || got.Horizon != wantVersion {
		t.Fatalf("after compaction: version=%d horizon=%d, want version=%d horizon=%d", got.Version, got.Horizon, wantVersion, wantVersion)
	}

	caughtUp, e := c.Changes(syncCtx, f.ID, wantVersion)
	if e != nil {
		t.Fatal(e)
	}
	if caughtUp.Full || caughtUp.Version != wantVersion || caughtUp.Horizon != wantVersion || len(caughtUp.Rows) != 0 {
		t.Fatalf("caught-up cursor: %+v", caughtUp)
	}

	for _, after := range []uint64{1, wantVersion - 1} {
		lagging, e := c.Changes(syncCtx, f.ID, after)
		if e != nil {
			t.Fatal(e)
		}
		if !lagging.Full || lagging.Version != wantVersion || lagging.Horizon != wantVersion || len(lagging.Rows) != 1 || lagging.Rows[0].PathID != keep.PathID {
			t.Fatalf("cursor %d below horizon %d: full=%v version=%d horizon=%d rows=%d", after, wantVersion, lagging.Full, lagging.Version, lagging.Horizon, len(lagging.Rows))
		}
	}
}

type dueCountPages struct {
	testStore
	ticketRows  atomic.Int64
	garbageRows atomic.Int64
}

func (m *dueCountPages) ticketPage(ctx context.Context, now int64, after, until dueKey, limit int) ([]surveyedTicket, error) {
	out, e := m.testStore.ticketPage(ctx, now, after, until, limit)
	m.ticketRows.Add(int64(len(out)))
	return out, e
}

func (m *dueCountPages) garbagePage(ctx context.Context, now int64, after, until dueKey, limit int) ([]dueKey, error) {
	out, e := m.testStore.garbagePage(ctx, now, after, until, limit)
	m.garbageRows.Add(int64(len(out)))
	return out, e
}

type ticketQueryKey struct{}

type ticketSelectTracer struct {
	mu   sync.Mutex
	most int64
}

func (r *ticketSelectTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if strings.Contains(d.SQL, "tickets") && strings.HasPrefix(strings.TrimSpace(d.SQL), "SELECT") {
		return context.WithValue(ctx, ticketQueryKey{}, true)
	}
	return ctx
}

func (r *ticketSelectTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryEndData) {
	if ctx.Value(ticketQueryKey{}) == true && d.CommandTag.Select() {
		r.mu.Lock()
		r.most = max(r.most, d.CommandTag.RowsAffected())
		r.mu.Unlock()
	}
}

func (r *ticketSelectTracer) read() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	most := r.most
	r.most = 0
	return most
}

func TestDueSweepsIdleCost(t *testing.T) {
	const total = 10_000
	_, m := testServer(t)
	tracer := &ticketSelectTracer{}
	if pg, ok := m.(*PostgresMetaStore); ok {
		var db *sql.DB
		conn, e := embedpg.SharedDB(t).Conn(syncCtx)
		if e != nil {
			t.Fatal(e)
		}
		e = conn.Raw(func(dc any) error {
			cfg := dc.(*stdlib.Conn).Conn().Config().Copy()
			cfg.Tracer = tracer
			cfg.OnNotification = nil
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

	blobs := NewMemoryBlobStore()
	pages := &dueCountPages{testStore: m}
	s := NewServer(pages, blobs)
	now := time.Unix(1_800_000_000, 0)
	s.Now = func() time.Time { return now }
	c := s.Client(owner)
	writer := Principal{Tenant: owner.Tenant, Subject: "writer"}
	f, _ := folderFor(t, c, Limits{
		MaxTotalBytes: 1 << 40,
		MaxFileBytes:  1 << 20,
		MaxFiles:      200_000,
		MaxRows:       200_000,
	})
	if e := c.Grant(syncCtx, f.ID, writer, Writer); e != nil {
		t.Fatal(e)
	}

	leasedID := fmt.Sprintf("%032x", total+1)
	future := now.Add(time.Hour)
	if e := m.Transaction(syncCtx, func(v *Metadata) error {
		epoch := v.Folders[f.ID].AuthEpoch
		for i := range total {
			id := fmt.Sprintf("%032x", i+1)
			v.Tickets[id] = Ticket{
				ID:            id,
				FolderID:      f.ID,
				BlobID:        id,
				PathID:        fmt.Sprintf("%064x", i+1),
				Principal:     writer,
				AuthEpoch:     epoch,
				SealedSize:    1,
				ReservedBytes: RowCost + 1,
				ReservedFiles: 1,
				ReservedRows:  1,
				Expires:       future,
			}
		}
		v.Tickets[leasedID] = Ticket{
			ID:            leasedID,
			FolderID:      f.ID,
			BlobID:        leasedID,
			PathID:        fmt.Sprintf("%064x", total+1),
			Principal:     writer,
			AuthEpoch:     epoch,
			SealedSize:    1,
			ReservedBytes: RowCost + 1,
			ReservedFiles: 1,
			ReservedRows:  1,
			Expires:       future,
			Writing:       true,
			Writer:        "other-authority",
			Lease:         future,
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}

	pages.ticketRows.Store(0)
	pages.garbageRows.Store(0)
	tracer.read()

	var dp deletePass
	phase, cancel := s.phase(syncCtx)
	err := s.retireTickets(phase, syncCtx, &dp)
	cancel()
	if err != nil || dp.join() != nil {
		t.Fatalf("idle retireTickets: %v / %v", err, dp.join())
	}
	if got := pages.ticketRows.Load(); got != 0 {
		t.Fatalf("idle retireTickets read %d ticket rows, want 0", got)
	}
	if postgresMode() {
		if most := tracer.read(); most != 0 {
			t.Fatalf("idle retireTickets Postgres SELECT returned %d rows, want 0", most)
		}
	}

	if e := c.Revoke(syncCtx, f.ID, writer); e != nil {
		t.Fatal(e)
	}
	for previous := total + 1; previous > 1; {
		if e := s.CollectGarbage(syncCtx); e != nil {
			t.Fatal(e)
		}
		var left int
		if e := m.Transaction(syncCtx, func(v *Metadata) error { left = len(v.Tickets); return nil }); e != nil {
			t.Fatal(e)
		}
		if left >= previous {
			t.Fatalf("retirement stalled at %d tickets", left)
		}
		previous = left
	}

	if e := m.Transaction(syncCtx, func(v *Metadata) error {
		if len(v.Tickets) != 1 {
			t.Fatalf("expected only leased writing ticket left, got %d tickets", len(v.Tickets))
		}
		kept, ok := v.Tickets[leasedID]
		if !ok || !kept.Writing || kept.Writer != "other-authority" {
			t.Fatalf("unexpected surviving ticket: %+v (ok=%v)", kept, ok)
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}

	pages.ticketRows.Store(0)
	tracer.read()
	phase2, cancel2 := s.phase(syncCtx)
	err = s.retireTickets(phase2, syncCtx, &dp)
	cancel2()
	if err != nil {
		t.Fatal(err)
	}
	if got := pages.ticketRows.Load(); got != 0 {
		t.Fatalf("post-revoke idle retireTickets read %d rows for surviving leased ticket, want 0", got)
	}
	if postgresMode() {
		if most := tracer.read(); most != 0 {
			t.Fatalf("post-revoke idle retireTickets Postgres SELECT returned %d rows, want 0", most)
		}
	}
}

type snapshotDeleteTracker struct {
	*MemoryBlobStore
	mu              sync.Mutex
	failBlob        string
	snapshotDeletes int
}

func (b *snapshotDeleteTracker) DownloadURL(_ context.Context, folder, id string, _ time.Duration) (string, error) {
	return "https://blobs.example/" + folder + "/" + id, nil
}

func (b *snapshotDeleteTracker) Delete(ctx context.Context, folder, id string) error {
	b.mu.Lock()
	if id == SnapshotBlobID {
		b.snapshotDeletes++
	}
	fail := b.failBlob
	b.mu.Unlock()
	if fail != "" && id == fail {
		return errors.New("held blob delete failure")
	}
	return b.MemoryBlobStore.Delete(ctx, folder, id)
}

func (b *snapshotDeleteTracker) snapshotDeleteCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.snapshotDeletes
}

func TestDeletedFolderNoSnapshotDeleteWhileRows(t *testing.T) {
	_, m := testServer(t)
	blobs := &snapshotDeleteTracker{MemoryBlobStore: NewMemoryBlobStore()}
	s := NewServer(m, blobs)
	s.SnapshotRows = 2
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})

	const n = 600
	seed := put(t, c, f, k, "seed", 0, []byte("seed"))
	heldBlob := fmt.Sprintf("%032x", 9<<40+1)
	if e := m.Transaction(syncCtx, func(v *Metadata) error {
		for i := 1; i < n; i++ {
			row := seed
			row.PathID = fmt.Sprintf("%064x", i)
			row.BlobID = fmt.Sprintf("%032x", 9<<40+i)
			v.Files[f.ID][row.PathID] = row
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	for i := 1; i < n; i++ {
		bid := fmt.Sprintf("%032x", 9<<40+i)
		if _, e := blobs.Put(syncCtx, f.ID, bid, strings.NewReader("x")); e != nil {
			t.Fatal(e)
		}
	}

	sv, url, e := c.Snapshot(syncCtx, f.ID)
	if e != nil || sv == 0 || url == "" {
		t.Fatalf("Snapshot: v=%d url=%q err=%v", sv, url, e)
	}
	if _, e = blobs.Size(syncCtx, f.ID, SnapshotBlobID); e != nil {
		t.Fatalf("snapshot not stored: %v", e)
	}
	blobs.mu.Lock()
	blobs.snapshotDeletes = 0
	blobs.mu.Unlock()

	if e = c.DeleteFolder(syncCtx, f.ID); e != nil {
		t.Fatal(e)
	}

	// While file rows still exist on the deleted folder, removeDeletedFolders
	// must not touch the snapshot blob.
	var dp deletePass
	phase, cancel := s.phase(syncCtx)
	if e = s.removeDeletedFolders(phase, syncCtx, &dp); e != nil {
		cancel()
		t.Fatal(e)
	}
	cancel()
	if got := blobs.snapshotDeleteCount(); got != 0 {
		t.Fatalf("removeDeletedFolders deleted snapshot %d times while %d file rows remained", got, n)
	}

	// Hold one garbage blob so retireDeletedFolders drains all 600 file rows
	// in a single pass (>512), but usage remains > 0 after collectGarbage.
	blobs.mu.Lock()
	blobs.failBlob = heldBlob
	blobs.mu.Unlock()
	if e = s.CollectGarbage(syncCtx); e == nil {
		t.Fatal("expected held blob delete failure")
	}
	if got := blobs.snapshotDeleteCount(); got != 0 {
		t.Fatalf("CollectGarbage deleted snapshot %d times while garbage usage remained", got)
	}
	if _, e = blobs.Size(syncCtx, f.ID, SnapshotBlobID); e != nil {
		t.Fatalf("snapshot vanished before usage reached 0: %v", e)
	}
	if e = m.Transaction(syncCtx, func(v *Metadata) error {
		if len(v.Files[f.ID]) != 0 {
			t.Fatalf("retireDeletedFolders left %d file rows after one pass; expected >512 drain loop", len(v.Files[f.ID]))
		}
		if len(v.Garbage) != 1 {
			t.Fatalf("expected 1 held garbage row, got %d", len(v.Garbage))
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}

	// Release the last blob: usage reaches 0, snapshot is deleted once, and
	// the folder record is removed.
	blobs.mu.Lock()
	blobs.failBlob = ""
	blobs.mu.Unlock()
	if e = s.CollectGarbage(syncCtx); e != nil {
		t.Fatal(e)
	}
	if got := blobs.snapshotDeleteCount(); got != 1 {
		t.Fatalf("snapshot delete count=%d after usage reached 0, want 1", got)
	}
	if _, e = blobs.Size(syncCtx, f.ID, SnapshotBlobID); e == nil {
		t.Fatal("snapshot survived folder record removal")
	}
	if e = m.Transaction(syncCtx, func(v *Metadata) error {
		if _, exists := v.Folders[f.ID]; exists {
			t.Fatal("deleted folder record still present after usage reached 0")
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
}

type settleConcurrencyStore struct {
	testStore
	inFlight atomic.Int32
	maxSeen  atomic.Int32
}

func (m *settleConcurrencyStore) Transaction(ctx context.Context, fn func(*Metadata) error) error {
	scope, ok := ScopeFromContext(ctx)
	track := ok && scope.Folder != "" && !scope.Principal.valid() && len(scope.Paths) > 0 && len(scope.Tickets) == 0 && len(scope.Garbage) == 0
	if track {
		cur := m.inFlight.Add(1)
		for {
			prev := m.maxSeen.Load()
			if cur <= prev || m.maxSeen.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer m.inFlight.Add(-1)
		if postgresMode() {
			time.Sleep(25 * time.Millisecond)
		}
	}
	return m.testStore.Transaction(ctx, fn)
}

func TestParallelTombstoneSettlement(t *testing.T) {
	_, m := testServer(t)
	wrapped := &settleConcurrencyStore{testStore: m}
	blobs := NewMemoryBlobStore()
	s := NewServer(wrapped, blobs)
	const foldersCount = 12
	folders := make([]Folder, foldersCount)
	rows := make([]Row, foldersCount)
	for i := range foldersCount {
		p := Principal{Tenant: fmt.Sprintf("t-%d", i), Subject: "owner"}
		ci := s.Client(p)
		f, k := folderFor(t, ci, Limits{})
		r := put(t, ci, f, k, "doc.txt", 0, []byte("payload"))
		if _, e := ci.Commit(syncCtx, f.ID, []Mutation{{PathID: r.PathID, BaseVersion: r.Version, Deleted: true}}); e != nil {
			t.Fatal(e)
		}
		folders[i] = f
		rows[i] = r
	}
	if e := s.CollectGarbage(syncCtx); e != nil {
		t.Fatal(e)
	}
	if postgresMode() {
		if peak := wrapped.maxSeen.Load(); peak < 2 || peak > 8 {
			t.Fatalf("tombstone settlement peak concurrency=%d, want in [2, 8]", peak)
		}
	}
	if e := m.Transaction(syncCtx, func(v *Metadata) error {
		for i, f := range folders {
			cur, ok := v.Files[f.ID][rows[i].PathID]
			if !ok || !cur.Deleted || cur.BlobID != "" || cur.SealedSize != 0 {
				t.Fatalf("folder %d tombstone not settled: %+v (ok=%v)", i, cur, ok)
			}
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
}

func TestMaintenanceLeaseLossCancelsContext(t *testing.T) {
	if !postgresMode() {
		t.Skip("Postgres maintenance lease test")
	}
	_, m := testServer(t)
	pg := m.(*PostgresMetaStore)
	s := NewServer(pg, NewMemoryBlobStore())

	t.Run("stolen lease", func(t *testing.T) {
		t.Cleanup(func() {
			_, _ = pg.db.ExecContext(syncCtx, `UPDATE `+pg.tbl("maintenance")+` SET expires=0`)
		})
		ctx := context.WithValue(syncCtx, maintenanceLeaseKey{}, 90*time.Millisecond)
		cancelled := make(chan error, 1)
		ran := false
		err := s.runMaintenance(ctx, func(mctx context.Context) error {
			ran = true
			if _, e := pg.db.ExecContext(syncCtx, `UPDATE `+pg.tbl("maintenance")+` SET holder='other-holder', expires=$1 WHERE id=1`, time.Now().Add(time.Minute).UnixNano()); e != nil {
				return e
			}
			select {
			case <-mctx.Done():
				cancelled <- mctx.Err()
				return nil
			case <-time.After(2 * time.Second):
				return errors.New("maintenance context was not cancelled after lease loss")
			}
		})
		if err != nil || !ran {
			t.Fatalf("runMaintenance: ran=%v err=%v", ran, err)
		}
		if got := <-cancelled; !errors.Is(got, context.Canceled) {
			t.Fatalf("mctx.Err()=%v, want context.Canceled", got)
		}
	})

	t.Run("renewal blocked past lease", func(t *testing.T) {
		ctx := context.WithValue(syncCtx, maintenanceLeaseKey{}, 120*time.Millisecond)
		ran := false
		err := s.runMaintenance(ctx, func(mctx context.Context) error {
			ran = true
			conn, e := pg.db.Conn(syncCtx)
			if e != nil {
				return e
			}
			defer conn.Close()
			tx, e := conn.BeginTx(syncCtx, nil)
			if e != nil {
				return e
			}
			defer tx.Rollback()
			if _, e = tx.ExecContext(syncCtx, `LOCK TABLE `+pg.tbl("maintenance")+` IN ACCESS EXCLUSIVE MODE`); e != nil {
				return e
			}
			select {
			case <-mctx.Done():
				return nil
			case <-time.After(2 * time.Second):
				return errors.New("maintenance context was not cancelled when renewal blocked past lease")
			}
		})
		if err != nil || !ran {
			t.Fatalf("runMaintenance: ran=%v err=%v", ran, err)
		}
	})
}
