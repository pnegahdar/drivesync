package engine

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pnegahdar/drivesync/internal/embedpg"
)

type shapeTracer struct {
	mu     sync.Mutex
	active bool
	seen   map[string]int
}

func (t *shapeTracer) start() {
	t.mu.Lock()
	t.active = true
	t.seen = map[string]int{}
	t.mu.Unlock()
}

func (t *shapeTracer) stop() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.active = false
	out := make([]string, 0, len(t.seen))
	for q := range t.seen {
		out = append(out, q)
	}
	sort.Strings(out)
	return out
}

func (t *shapeTracer) countMatching(sub string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	total := 0
	for q, n := range t.seen {
		if strings.Contains(q, sub) {
			total += n
		}
	}
	return total
}

func (t *shapeTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	switch strings.ToLower(strings.TrimSpace(q.SQL)) {
	case "begin", "commit", "rollback", "begin isolation level read committed", "begin isolation level repeatable read read only":
		return ctx
	}
	if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(q.SQL)), "LISTEN ") {
		return ctx
	}
	t.mu.Lock()
	if t.active {
		if t.seen == nil {
			t.seen = map[string]int{}
		}
		t.seen[q.SQL]++
	}
	t.mu.Unlock()
	return ctx
}

func (t *shapeTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func openTracedPostgres(t *testing.T) (*PostgresMetaStore, *shapeTracer) {
	t.Helper()
	reviewSkip(t)
	shared := embedpg.SharedDB(t)
	conn, err := shared.Conn(syncCtx)
	if err != nil {
		t.Fatal(err)
	}
	tracer := &shapeTracer{}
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
	db.SetMaxOpenConns(4)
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

func TestFixedStatementShapes(t *testing.T) {
	pg, tracer := openTracedPostgres(t)
	s := NewServer(pg, NewMemoryBlobStore())
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	data := []byte("fixed-shape payload")

	// Seed 4 files so an overwrite batch inside the traced commits also exercises
	// garbage insertion via unnest.
	overwrite := make([]Mutation, 4)
	for i := range 4 {
		name := fmt.Sprintf("seed-%d", i)
		prev := put(t, c, f, k, name, 0, data)
		ticket, err := s.Reserve(syncCtx, owner, f.ID, UploadRequest{PathID: prev.PathID, BaseVersion: prev.Version, SealedSize: SealedSize(int64(len(data)))})
		if err != nil {
			t.Fatal(err)
		}
		if err = s.Upload(syncCtx, owner, f.ID, ticket, bytes.NewReader(sealedBody(t, k, f, prev.PathID, ticket.BlobID, data))); err != nil {
			t.Fatal(err)
		}
		meta, err := SealMetadata(k, f.ID, prev.PathID, FileMetadata{Path: name, BlobID: ticket.BlobID, Size: int64(len(data)), Mode: 0600, Hash: hashBytes(data)})
		if err != nil {
			t.Fatal(err)
		}
		overwrite[i] = Mutation{PathID: prev.PathID, BaseVersion: prev.Version, TicketID: ticket.ID, Metadata: meta}
	}

	// Prepare one uploaded ticket for every commit of batch size 1..256, plus
	// multi-ticket write batches up to 256.
	singleTickets := make([]Mutation, 256)
	for i := range 256 {
		name := fmt.Sprintf("single-%03d", i)
		ticket, meta := uploadedTicket(t, s, owner, f, k, name, data)
		pid, err := PathID(k, f.ID, name)
		if err != nil {
			t.Fatal(err)
		}
		singleTickets[i] = Mutation{PathID: pid, TicketID: ticket.ID, Metadata: meta}
	}

	multiSizes := []int{1, 2, 3, 5, 8, 16, 32, 64, 128, 256}
	multiBatches := make([][]Mutation, len(multiSizes))
	for bi, n := range multiSizes {
		batch := make([]Mutation, n)
		for j := range n {
			name := fmt.Sprintf("multi-%d-%03d", bi, j)
			ticket, meta := uploadedTicket(t, s, owner, f, k, name, data)
			pid, err := PathID(k, f.ID, name)
			if err != nil {
				t.Fatal(err)
			}
			batch[j] = Mutation{PathID: pid, TicketID: ticket.ID, Metadata: meta}
		}
		multiBatches[bi] = batch
	}

	deleteIdx := 0
	tracer.start()
	for size := 1; size <= 256; size++ {
		batch := make([]Mutation, 0, size)
		batch = append(batch, singleTickets[size-1])
		for len(batch) < size {
			pid := fmt.Sprintf("%064x", 0x100000+deleteIdx)
			deleteIdx++
			batch = append(batch, Mutation{PathID: pid, Deleted: true})
		}
		if _, err := c.Commit(syncCtx, f.ID, batch); err != nil {
			t.Fatalf("commit size %d: %v", size, err)
		}
	}
	for bi, batch := range multiBatches {
		if _, err := c.Commit(syncCtx, f.ID, batch); err != nil {
			t.Fatalf("multi commit %d (len %d): %v", bi, len(batch), err)
		}
	}
	if _, err := c.Commit(syncCtx, f.ID, overwrite); err != nil {
		t.Fatalf("overwrite commit: %v", err)
	}
	shapes := tracer.stop()
	t.Logf("distinct SQL statements across commits 1..256: %d", len(shapes))
	if len(shapes) > 16 {
		t.Fatalf("got %d distinct statement shapes, want <= 16:\n%s", len(shapes), strings.Join(shapes, "\n"))
	}
}

type authCounterStore struct {
	testStore
	calls atomic.Int64
}

func (a *authCounterStore) authorize(ctx context.Context, p Principal, id string, write bool, ticket, blob string, now time.Time) (Ticket, error) {
	a.calls.Add(1)
	return a.testStore.authorize(ctx, p, id, write, ticket, blob, now)
}

type probeFirstRead struct {
	r           io.Reader
	onFirstRead func()
	once        sync.Once
}

func (p *probeFirstRead) Read(b []byte) (int, error) {
	p.once.Do(p.onFirstRead)
	return p.r.Read(b)
}

func TestFirstReadDoesNotReauthorize(t *testing.T) {
	s, m := testServer(t)
	clock := newReviewClock(time.Now())
	s.Now = clock.now
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{MaxTotalBytes: 1 << 20, MaxFileBytes: 1 << 20, MaxRows: 100})
	reader := Principal{"tenant", "reader"}
	if err := c.Grant(syncCtx, f.ID, reader, Reader); err != nil {
		t.Fatal(err)
	}
	payload := []byte("already-authorized stream bytes")
	row := put(t, c, f, k, "downloadable", 0, payload)

	counted := &authCounterStore{testStore: m}
	tracked := NewServer(counted, s.Blobs)
	tracked.Now = clock.now

	// 1. Download: entry + first Read (and full body read) before 1s makes 1 auth query.
	counted.calls.Store(0)
	rc, err := tracked.Download(syncCtx, reader, f.ID, row.BlobID)
	if err != nil {
		t.Fatal(err)
	}
	first := make([]byte, 8)
	if _, err := io.ReadFull(rc, first); err != nil {
		rc.Close()
		t.Fatal(err)
	}
	if got := counted.calls.Load(); got != 1 {
		rc.Close()
		t.Fatalf("Download + first Read made %d auth queries before 1s, want 1", got)
	}
	// Advancing clock past streamCheckInterval (1s) re-authorizes on the next Read.
	clock.set(clock.now().Add(streamCheckInterval + 10*time.Millisecond))
	if err := c.Revoke(syncCtx, f.ID, reader); err != nil {
		rc.Close()
		t.Fatal(err)
	}
	if _, err := rc.Read(first); !errors.Is(err, ErrDenied) {
		rc.Close()
		t.Fatalf("Read after 1s + revoke returned %v, want ErrDenied", err)
	}
	rc.Close()
	if got := counted.calls.Load(); got != 2 {
		t.Fatalf("Download after 1s elapsed made %d auth queries, want 2", got)
	}

	// 2. uploadAgain: entry + first Read before 1s makes 1 auth query.
	ticket, _ := uploadedTicket(t, s, owner, f, k, "repeated-upload", payload)
	body := sealedBody(t, k, f, ticket.PathID, ticket.BlobID, payload)
	counted.calls.Store(0)
	var atFirstRead int64
	probe := &probeFirstRead{
		r:           bytes.NewReader(body),
		onFirstRead: func() { atFirstRead = counted.calls.Load() },
	}
	if err := tracked.Upload(syncCtx, owner, f.ID, ticket, probe); err != nil {
		t.Fatal(err)
	}
	if atFirstRead != 1 {
		t.Fatalf("uploadAgain made %d auth queries through first Read before 1s, want 1", atFirstRead)
	}
}

func TestScopedWritesSkipAllGrantsAndBatchDeletes(t *testing.T) {
	var s *Server
	var pg *PostgresMetaStore
	var tracer *shapeTracer
	if postgresMode() {
		pg, tracer = openTracedPostgres(t)
		s = NewServer(pg, NewMemoryBlobStore())
	} else {
		var m testStore
		s, m = testServer(t)
		_ = m
	}

	ownerClient := s.Client(owner)
	f, k := folderFor(t, ownerClient, Limits{MaxTotalBytes: 4 << 20, MaxFileBytes: 1 << 20, MaxRows: 500})

	writers := make([]Principal, 8)
	readers := make([]Principal, 8)
	for i := range 8 {
		writers[i] = Principal{"tenant", fmt.Sprintf("writer-%d", i)}
		readers[i] = Principal{"tenant", fmt.Sprintf("reader-%d", i)}
		if err := ownerClient.Grant(syncCtx, f.ID, writers[i], Writer); err != nil {
			t.Fatal(err)
		}
		if err := ownerClient.Grant(syncCtx, f.ID, readers[i], Reader); err != nil {
			t.Fatal(err)
		}
	}

	// A writer's Reserve + Upload + Commit must not load all grants or touch grants writes.
	wClient := s.Client(writers[0])
	if tracer != nil {
		tracer.start()
	}
	first := put(t, wClient, f, k, "writer-file-1", 0, []byte("hello"))
	second := put(t, wClient, f, k, "writer-file-2", 0, []byte("world"))
	third := put(t, wClient, f, k, "writer-file-3", 0, []byte("batch"))
	if tracer != nil {
		_ = tracer.stop()
		if n := tracer.countMatching("INSERT INTO grants"); n != 0 {
			t.Fatalf("non-owner write executed %d INSERT INTO grants queries, want 0", n)
		}
		if n := tracer.countMatching("DELETE FROM grants"); n != 0 {
			t.Fatalf("non-owner write executed %d DELETE FROM grants queries, want 0", n)
		}
		if n := tracer.countMatching("FROM grants WHERE folder"); n != 0 {
			t.Fatalf("non-owner write queried grants inside persistScoped %d times (should reuse lockScope), want 0", n)
		}
	}

	// All 16 grants remain intact and ListFolders works in 1 auto-commit round trip on PG,
	// excluding deleted folders.
	deletedFolder, _ := folderFor(t, ownerClient, Limits{})
	if err := ownerClient.DeleteFolder(syncCtx, deletedFolder.ID); err != nil {
		t.Fatal(err)
	}
	if tracer != nil {
		tracer.start()
	}
	listed, err := ownerClient.ListFolders(syncCtx)
	if err != nil {
		t.Fatal(err)
	}
	if tracer != nil {
		shapes := tracer.stop()
		if len(shapes) != 1 {
			t.Fatalf("Postgres ListFolders executed %d distinct statements (want 1 auto-commit SELECT): %v", len(shapes), shapes)
		}
	}
	if len(listed) != 1 || listed[0].ID != f.ID {
		t.Fatalf("ListFolders returned %+v, want only %s", listed, f.ID)
	}
	for _, p := range append(append([]Principal{}, writers...), readers...) {
		got, err := s.Client(p).ListFolders(syncCtx)
		if err != nil || len(got) != 1 || got[0].ID != f.ID {
			t.Fatalf("principal %v ListFolders = %+v, %v", p, got, err)
		}
	}

	// Batch file delete in persistScoped: tombstone compaction removes 3 rows in 1 statement on PG.
	s.TombstoneTTL = time.Millisecond
	if _, err := wClient.Commit(syncCtx, f.ID, []Mutation{
		{PathID: first.PathID, BaseVersion: first.Version, Deleted: true},
		{PathID: second.PathID, BaseVersion: second.Version, Deleted: true},
		{PathID: third.PathID, BaseVersion: third.Version, Deleted: true},
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	if tracer != nil {
		tracer.start()
	}
	if err := s.CollectGarbage(syncCtx); err != nil {
		t.Fatal(err)
	}
	if tracer != nil {
		_ = tracer.stop()
		if n := tracer.countMatching("DELETE FROM files"); n != 1 {
			t.Fatalf("batch file compaction of 3 rows executed %d DELETE FROM files statements, want 1", n)
		}
	}

	// Batch grant delete in persistScoped: DeleteFolder drops all 17 grants in 1 statement on PG.
	if tracer != nil {
		tracer.start()
	}
	if err := ownerClient.DeleteFolder(syncCtx, f.ID); err != nil {
		t.Fatal(err)
	}
	if tracer != nil {
		_ = tracer.stop()
		if n := tracer.countMatching("DELETE FROM grants"); n != 1 {
			t.Fatalf("DeleteFolder with 17 grants executed %d DELETE FROM grants statements, want 1", n)
		}
	}
	for _, p := range append([]Principal{owner}, writers[0], readers[0]) {
		got, err := s.Client(p).ListFolders(syncCtx)
		if err != nil || len(got) != 0 {
			t.Fatalf("after DeleteFolder, %v ListFolders = %+v, %v", p, got, err)
		}
	}
}

type slowUploadURLStore struct {
	*MemoryBlobStore
	blockSign     bool
	blockUploaded bool
	sawSignDL     atomic.Bool
	sawUploadDL   atomic.Bool
}

func (b *slowUploadURLStore) UploadURL(ctx context.Context, folder, id string, size int64, ttl time.Duration) (string, http.Header, error) {
	if _, ok := ctx.Deadline(); ok {
		b.sawSignDL.Store(true)
	}
	if b.blockSign {
		<-ctx.Done()
		return "", nil, ctx.Err()
	}
	return "https://blob.example/" + folder + "/" + id, nil, nil
}

func (b *slowUploadURLStore) Uploaded(ctx context.Context, folder, id string) (int64, error) {
	if _, ok := ctx.Deadline(); ok {
		b.sawUploadDL.Store(true)
	}
	if b.blockUploaded {
		<-ctx.Done()
		return 0, ctx.Err()
	}
	return b.MemoryBlobStore.Size(ctx, folder, id)
}

func TestDirectUploadStoreTimeouts(t *testing.T) {
	if directStoreTimeout != 30*time.Second {
		t.Fatalf("default directStoreTimeout = %v, want 30s", directStoreTimeout)
	}
	prev := directStoreTimeout
	directStoreTimeout = 25 * time.Millisecond
	t.Cleanup(func() { directStoreTimeout = prev })

	store := &slowUploadURLStore{MemoryBlobStore: NewMemoryBlobStore(), blockSign: true}
	m := openMeta(t)
	s := NewServer(m, store)
	c := s.Client(owner)
	f, k := folderFor(t, c, Limits{})
	pid, err := PathID(k, f.ID, "file")
	if err != nil {
		t.Fatal(err)
	}
	ticket, err := s.Reserve(context.Background(), owner, f.ID, UploadRequest{PathID: pid, SealedSize: 64})
	if err != nil {
		t.Fatal(err)
	}

	// Hung UploadURL times out cleanly into empty fallback without cancelling caller ctx.
	d, err := s.UploadURL(context.Background(), owner, f.ID, ticket)
	if err != nil || d.URL != "" {
		t.Fatalf("timed-out UploadURL = (%+v, %v), want empty fallback and nil err", d, err)
	}
	if !store.sawSignDL.Load() {
		t.Fatal("UploadURL did not set a context deadline")
	}

	// Let UploadURL succeed, then hang Uploaded: UploadDone returns transient unavailable error.
	store.blockSign = false
	store.blockUploaded = true
	d, err = s.UploadURL(context.Background(), owner, f.ID, ticket)
	if err != nil || d.URL == "" {
		t.Fatalf("UploadURL = (%+v, %v), want signed URL", d, err)
	}
	err = s.UploadDone(context.Background(), owner, f.ID, ticket)
	if err == nil || !strings.Contains(err.Error(), "stored size unavailable") {
		t.Fatalf("timed-out UploadDone = %v, want stored size unavailable", err)
	}
	if !store.sawUploadDL.Load() {
		t.Fatal("Uploaded did not set a context deadline")
	}
}
