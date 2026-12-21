package engine

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pnegahdar/drivesync/internal/embedpg"
)

func TestSchemaBootNoDDLAtV3(t *testing.T) {
	reviewSkip(t)
	db := embedpg.SharedDB(t)
	schema := embedpg.NewSchema()
	t.Cleanup(func() { embedpg.DropSchema(db, schema) })

	ctx := context.Background()
	initial, err := OpenPostgresMetaStore(ctx, db, schema)
	if err != nil {
		t.Fatal(err)
	}
	defer initial.Close()
	if !initial.isNative() {
		t.Fatal("fresh install did not start in native v3 mode")
	}

	// Hold ACCESS SHARE on tickets (and folders/files/garbage) inside an open
	// transaction, plus the schema advisory lock on another connection, so any
	// DDL or lockSchema attempt would block and time out.
	holdTx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer holdTx.Rollback()
	if _, err := holdTx.ExecContext(ctx, "SET LOCAL idle_in_transaction_session_timeout = '30s'"); err != nil {
		t.Fatal(err)
	}
	for _, tbl := range []string{"tickets", "folders", "files", "garbage"} {
		if _, err := holdTx.ExecContext(ctx, "LOCK TABLE "+initial.tbl(tbl)+" IN ACCESS SHARE MODE"); err != nil {
			t.Fatal(err)
		}
	}

	lockConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = lockConn.ExecContext(context.Background(), "SELECT pg_advisory_unlock($1, hashtext($2))", lockMaintenance, schema)
		lockConn.Close()
	}()
	if _, err := lockConn.ExecContext(ctx, "SELECT pg_advisory_lock($1, hashtext($2))", lockMaintenance, schema); err != nil {
		t.Fatal(err)
	}

	bootCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	second, err := OpenPostgresMetaStore(bootCtx, db, schema)
	if err != nil {
		t.Fatalf("boot at v3 failed while ACCESS SHARE and lockSchema were held: %v", err)
	}
	defer second.Close()

	if !second.isNative() {
		t.Fatal("second store at v3 did not enable native reads")
	}
	if second.creationKey() != initial.creationKey() {
		t.Fatal("creation key mismatch on v3 fast-path boot")
	}

	var exclusiveLocks int
	if err := holdTx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pg_locks l
JOIN pg_class c ON c.oid = l.relation
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND l.mode = 'AccessExclusiveLock'`, schema).Scan(&exclusiveLocks); err != nil {
		t.Fatal(err)
	}
	if exclusiveLocks != 0 {
		t.Fatalf("found %d AccessExclusiveLock entries in pg_locks during v3 boot", exclusiveLocks)
	}
}

func seedV1PostgresSchema(t *testing.T, db *sql.DB, schema string) {
	t.Helper()
	ident := `"` + schema + `"`
	fn := func(name string) string { return ident + "." + name }
	tbl := func(name string) string { return ident + "." + name }
	ddl := []string{
		`CREATE SCHEMA ` + ident,
		`CREATE TABLE ` + ident + `.folders (id TEXT PRIMARY KEY, owner TEXT NOT NULL, name TEXT NOT NULL DEFAULT '', live INTEGER NOT NULL DEFAULT 1, data BYTEA NOT NULL)`,
		`CREATE UNIQUE INDEX folder_names ON ` + ident + `.folders (owner, name) WHERE live <> 0`,
		`CREATE TABLE ` + ident + `.grants (folder TEXT NOT NULL, principal TEXT NOT NULL, data BYTEA NOT NULL, PRIMARY KEY(folder, principal))`,
		`CREATE INDEX grants_principal ON ` + ident + `.grants(principal, folder)`,
		`CREATE INDEX folders_owner ON ` + ident + `.folders(owner)`,
		`CREATE TABLE ` + ident + `.files (folder TEXT NOT NULL, path TEXT NOT NULL, data BYTEA NOT NULL, PRIMARY KEY(folder, path))`,
		`CREATE OR REPLACE FUNCTION ` + ident + `.ds_file_version(data bytea) RETURNS bigint LANGUAGE sql IMMUTABLE AS $$ SELECT NULLIF(convert_from(data, 'UTF8')::jsonb->>'Version', '')::bigint $$`,
		`CREATE OR REPLACE FUNCTION ` + ident + `.ds_file_blob(data bytea) RETURNS text LANGUAGE sql IMMUTABLE AS $$ SELECT convert_from(data, 'UTF8')::jsonb->>'BlobID' $$`,
		`CREATE OR REPLACE FUNCTION ` + ident + `.ds_file_deleted(data bytea) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$ SELECT COALESCE((convert_from(data, 'UTF8')::jsonb->>'Deleted') = 'true', false) $$`,
		`CREATE OR REPLACE FUNCTION ` + ident + `.ds_file_deleted_at(data bytea) RETURNS bigint LANGUAGE sql IMMUTABLE AS $$ SELECT COALESCE(NULLIF(convert_from(data, 'UTF8')::jsonb->>'DeletedAt', '')::bigint, 0) $$`,
		`CREATE INDEX files_version ON ` + ident + `.files (folder, ` + ident + `.ds_file_version(data), path)`,
		`CREATE INDEX files_blob ON ` + ident + `.files (folder, ` + ident + `.ds_file_blob(data))`,
		`CREATE TABLE ` + ident + `.tickets (id TEXT PRIMARY KEY, folder TEXT NOT NULL, data BYTEA NOT NULL, path TEXT NOT NULL DEFAULT '')`,
		`CREATE INDEX tickets_folder_path ON ` + ident + `.tickets(folder, path)`,
		`CREATE INDEX tickets_folder ON ` + ident + `.tickets(folder, id)`,
		`CREATE TABLE ` + ident + `.garbage (id TEXT PRIMARY KEY, folder TEXT NOT NULL, size BIGINT NOT NULL DEFAULT 0, writing INTEGER NOT NULL DEFAULT 0, data BYTEA NOT NULL)`,
		`CREATE INDEX garbage_folder ON ` + ident + `.garbage(folder, id)`,
		`CREATE TABLE ` + ident + `.accounts (id TEXT PRIMARY KEY, data BYTEA NOT NULL)`,
		`CREATE TABLE ` + ident + `.settings (id TEXT PRIMARY KEY, value BYTEA NOT NULL)`,
		`CREATE TABLE ` + ident + `.maintenance (id INTEGER PRIMARY KEY, holder TEXT NOT NULL, expires BIGINT NOT NULL)`,
		`CREATE INDEX folders_deleted ON ` + tbl("folders") + ` (id) WHERE live = 0`,
		`CREATE INDEX files_tombstone_blobs ON ` + tbl("files") + ` (` + fn("ds_file_deleted_at") + `(data), folder, path) WHERE ` + fn("ds_file_deleted") + `(data) AND ` + fn("ds_file_blob") + `(data) <> ''`,
		`CREATE INDEX files_tombstone_bare ON ` + tbl("files") + ` (` + fn("ds_file_deleted_at") + `(data), folder, path) WHERE ` + fn("ds_file_deleted") + `(data) AND COALESCE(` + fn("ds_file_blob") + `(data), '') = ''`,
	}
	for _, q := range ddl {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("seed v1 DDL (%s): %v", q, err)
		}
	}
	key := NewFolderKey()
	if _, err := db.Exec("INSERT INTO "+tbl("settings")+" (id, value) VALUES ('creation_key', $1)", key[:]); err != nil {
		t.Fatal(err)
	}
}

func TestSchemaMigrateV1ToV3Live(t *testing.T) {
	reviewSkip(t)
	db := embedpg.SharedDB(t)
	schema := embedpg.NewSchema()
	t.Cleanup(func() { embedpg.DropSchema(db, schema) })

	seedV1PostgresSchema(t, db, schema)
	ident := `"` + schema + `"`

	folderA, folderB := randomID(), randomID()
	ownerJSON, _ := json.Marshal(Owner)
	baseTime := time.Date(2026, 12, 21, 4, 34, 48, 123456789, time.UTC)

	putRawFolder := func(id, name string, ver uint64, allocated bool, snapVer, snapHor uint64) {
		rec := FolderRecord{
			AuthEpoch:       randomID(),
			Folder:          Folder{ID: id, Owner: owner, Name: name, Version: ver},
			Allocated:       allocated,
			SnapshotVersion: snapVer,
			SnapshotHorizon: snapHor,
		}
		raw, err := json.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO `+ident+`.folders (id, owner, name, live, data) VALUES ($1, $2, $3, 1, $4)
ON CONFLICT (id) DO UPDATE SET data = excluded.data, name = excluded.name`, id, principalKey(owner), name, raw); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO `+ident+`.grants (folder, principal, data) VALUES ($1, $2, $3)
ON CONFLICT (folder, principal) DO UPDATE SET data = excluded.data`, id, principalKey(owner), ownerJSON); err != nil {
			t.Fatal(err)
		}
	}
	putRawFolder(folderA, "alpha", 10, false, 0, 0)
	putRawFolder(folderB, "beta", 25, true, 20, 5)

	// Seed v1 tickets and garbage (data-only, no native due/blob/writing columns yet).
	seedTickets := []Ticket{
		{ID: randomID(), FolderID: folderA, BlobID: randomID(), PathID: fmt.Sprintf("%064x", 1), Principal: owner, Expires: baseTime.Add(5 * time.Minute)},
		{ID: randomID(), FolderID: folderB, BlobID: randomID(), PathID: fmt.Sprintf("%064x", 2), Principal: owner, Writing: true, Writer: "v058-pod", Lease: baseTime.Add(8 * time.Minute), Expires: baseTime.Add(3 * time.Minute)},
	}
	for _, tk := range seedTickets {
		raw, _ := json.Marshal(tk)
		if _, err := db.Exec(`INSERT INTO `+ident+`.tickets (id, folder, path, data) VALUES ($1, $2, $3, $4)`, tk.ID, tk.FolderID, tk.PathID, raw); err != nil {
			t.Fatal(err)
		}
	}
	seedGarbage := []Garbage{
		{FolderID: folderA, BlobID: randomID(), Owner: owner, Size: 512},
		{FolderID: folderB, BlobID: randomID(), Owner: owner, Size: 1024, Writing: true, Writer: "v058-pod", Lease: baseTime.Add(7 * time.Minute)},
		{FolderID: folderB, BlobID: randomID(), Owner: owner, Size: 2048, Writing: false, Writer: directWriter, Lease: baseTime.Add(15 * time.Minute)},
	}
	for _, g := range seedGarbage {
		raw, _ := json.Marshal(g)
		w := 0
		if g.Writing {
			w = 1
		}
		if _, err := db.Exec(`INSERT INTO `+ident+`.garbage (id, folder, size, writing, data) VALUES ($1, $2, $3, $4, $5)`, g.FolderID+"/"+g.BlobID, g.FolderID, g.Size, w, raw); err != nil {
			t.Fatal(err)
		}
	}

	// Seed 4,500 v1 files rows across multiple 2,000-row backfill batches: live, tombstone-with-blob, and bare tombstone.
	const initialFiles = 4500
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < initialFiles; i++ {
		pid := fmt.Sprintf("%064x", i+1)
		r := Row{FolderID: folderA, PathID: pid, Version: uint64(i%10) + 1}
		switch i % 3 {
		case 0:
			r.BlobID = randomID()
			r.SealedSize = 64
		case 1:
			r.BlobID = randomID()
			r.Deleted = true
			r.DeletedAt = baseTime.Add(time.Duration(i) * time.Millisecond).UnixNano()
		case 2:
			r.BlobID = ""
			r.Deleted = true
			r.DeletedAt = baseTime.Add(time.Duration(i) * time.Millisecond).UnixNano()
		}
		raw, _ := json.Marshal(r)
		if _, err := tx.Exec(`INSERT INTO `+ident+`.files (folder, path, data) VALUES ($1, $2, $3)`, folderA, pid, raw); err != nil {
			tx.Rollback()
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// Start a concurrent v0.5.8-style writer doing raw data-only upserts while v0.5.9 boots and migrates!
	stopWriter := make(chan struct{})
	var writerWG sync.WaitGroup
	var writerErr atomic.Value
	var legacyWrites atomic.Int64
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		seq := uint64(100)
		for {
			select {
			case <-stopWriter:
				return
			default:
			}
			seq++
			// Update an existing row and insert a brand-new row using v0.5.8 raw data-only SQL.
			for _, idx := range []uint64{(seq % 4500) + 1, 10000 + seq} {
				pid := fmt.Sprintf("%064x", idx)
				r := Row{
					FolderID:  folderA,
					PathID:    pid,
					BlobID:    randomID(),
					Version:   seq,
					Deleted:   seq%4 == 0,
					DeletedAt: int64(seq * 1000),
				}
				if r.Deleted && seq%8 == 0 {
					r.BlobID = ""
				}
				raw, _ := json.Marshal(r)
				if _, err := db.Exec(`INSERT INTO `+ident+`.files (folder, path, data) VALUES ($1, $2, $3)
ON CONFLICT (folder, path) DO UPDATE SET data = excluded.data`, folderA, pid, raw); err != nil {
					if isLockRetryable(err) {
						continue
					}
					writerErr.Store(err)
					return
				}
			}
			fRec := FolderRecord{
				AuthEpoch:       "epoch-v058",
				Folder:          Folder{ID: folderA, Owner: owner, Name: "alpha", Version: seq},
				Allocated:       seq%2 == 0,
				SnapshotVersion: seq / 2,
				SnapshotHorizon: seq / 4,
			}
			fRaw, _ := json.Marshal(fRec)
			if _, err := db.Exec(`UPDATE `+ident+`.folders SET data = $1 WHERE id = $2`, fRaw, folderA); err != nil && !isLockRetryable(err) {
				writerErr.Store(err)
				return
			}
			tk := Ticket{
				ID:        fmt.Sprintf("%032x", seq),
				FolderID:  folderB,
				BlobID:    randomID(),
				PathID:    fmt.Sprintf("%064x", 50000+seq),
				Principal: owner,
				Writing:   seq%2 == 1,
				Writer:    "v058-pod",
				Expires:   baseTime.Add(time.Duration(seq) * time.Second),
				Lease:     baseTime.Add(time.Duration(seq+300) * time.Second),
			}
			tRaw, _ := json.Marshal(tk)
			if _, err := db.Exec(`INSERT INTO `+ident+`.tickets (id, folder, path, data) VALUES ($1, $2, $3, $4)
ON CONFLICT (id) DO UPDATE SET data = excluded.data`, tk.ID, tk.FolderID, tk.PathID, tRaw); err != nil && !isLockRetryable(err) {
				writerErr.Store(err)
				return
			}
			legacyWrites.Add(1)
			time.Sleep(2 * time.Millisecond)
		}
	}()

	// Wait until the v0.5.8 writer is actively running, then boot two v0.5.9 stores.
	for legacyWrites.Load() < 3 {
		if err, ok := writerErr.Load().(error); ok && err != nil {
			close(stopWriter)
			writerWG.Wait()
			t.Fatal(err)
		}
		time.Sleep(2 * time.Millisecond)
	}

	ctx := context.Background()
	pg1, err := OpenPostgresMetaStore(ctx, db, schema)
	if err != nil {
		close(stopWriter)
		writerWG.Wait()
		t.Fatalf("v1->v2 boot pg1: %v", err)
	}
	defer pg1.Close()

	pg2, err := OpenPostgresMetaStore(ctx, db, schema)
	if err != nil {
		close(stopWriter)
		writerWG.Wait()
		t.Fatalf("v2 boot pg2: %v", err)
	}
	defer pg2.Close()
	awaitPostgresListener(t, pg2)

	// Verify v2 state right after boot before migrateFiles runs.
	var schemaVal string
	if err := db.QueryRow(`SELECT convert_from(value, 'UTF8') FROM ` + pg1.tbl("settings") + ` WHERE id='schema'`).Scan(&schemaVal); err != nil || schemaVal != "2" {
		close(stopWriter)
		writerWG.Wait()
		t.Fatalf("schema after v1->v2 boot = %q, err = %v; want 2", schemaVal, err)
	}
	if pg1.isNative() || pg2.isNative() {
		close(stopWriter)
		writerWG.Wait()
		t.Fatal("native reads enabled before migrateFiles completed")
	}
	// A spoofed !schema notify while settings('schema') is still 2 must not flip native.
	if _, err := db.Exec(`SELECT pg_notify($1, '!schema')`, pg2.channel); err != nil {
		close(stopWriter)
		writerWG.Wait()
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if pg2.isNative() {
		close(stopWriter)
		writerWG.Wait()
		t.Fatal("spoofed !schema flipped native while schema=2")
	}

	// Run migrateFiles through CollectGarbage while the v0.5.8 writer continues concurrently.
	s1 := NewServer(pg1, NewMemoryBlobStore())
	// Set s1.Now before baseTime so ticket retirement doesn't delete our test tickets during migration.
	s1.Now = func() time.Time { return baseTime.Add(-time.Hour) }
	if err := s1.CollectGarbage(ctx); err != nil {
		close(stopWriter)
		writerWG.Wait()
		t.Fatalf("CollectGarbage (migrateFiles): %v", err)
	}

	// Let the v0.5.8 writer execute several post-v3 writes too, then stop it.
	afterV3 := legacyWrites.Load()
	for legacyWrites.Load() < afterV3+5 {
		if err, ok := writerErr.Load().(error); ok && err != nil {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	close(stopWriter)
	writerWG.Wait()
	if err, ok := writerErr.Load().(error); ok && err != nil {
		t.Fatalf("concurrent v0.5.8 writer failed: %v", err)
	}

	if !pg1.isNative() {
		t.Fatal("pg1 did not switch to native at v3")
	}
	// pg2's listener receives !schema and flips native after re-reading settings.
	deadline := time.Now().Add(3 * time.Second)
	for !pg2.isNative() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !pg2.isNative() {
		t.Fatal("pg2 did not switch to native after !schema notification")
	}

	if err := db.QueryRow(`SELECT convert_from(value, 'UTF8') FROM ` + pg1.tbl("settings") + ` WHERE id='schema'`).Scan(&schemaVal); err != nil || schemaVal != "3" {
		t.Fatalf("final schema = %q, err = %v; want 3", schemaVal, err)
	}

	// Every row in files must have non-null native columns equal to ds_file_*(data).
	var badFiles int
	if err := db.QueryRow(`SELECT COUNT(*) FROM ` + pg1.tbl("files") + ` WHERE
		version IS NULL OR blob IS NULL OR deleted IS NULL OR deleted_at IS NULL OR
		version <> COALESCE(` + pg1.fn("ds_file_version") + `(data), 0) OR
		blob <> COALESCE(` + pg1.fn("ds_file_blob") + `(data), '') OR
		deleted <> ` + pg1.fn("ds_file_deleted") + `(data) OR
		deleted_at <> ` + pg1.fn("ds_file_deleted_at") + `(data)`).Scan(&badFiles); err != nil {
		t.Fatal(err)
	}
	if badFiles != 0 {
		t.Fatalf("%d files rows had native columns mismatching JSON data", badFiles)
	}

	// Check folders native columns against JSON.
	fRows, err := db.Query(`SELECT data, version, allocated, snapshot_version, snapshot_horizon FROM ` + pg1.tbl("folders"))
	if err != nil {
		t.Fatal(err)
	}
	defer fRows.Close()
	for fRows.Next() {
		var raw []byte
		var ver, snapVer, snapHor int64
		var alloc bool
		if err := fRows.Scan(&raw, &ver, &alloc, &snapVer, &snapHor); err != nil {
			t.Fatal(err)
		}
		var rec FolderRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			t.Fatal(err)
		}
		if uint64(ver) != rec.Folder.Version || alloc != rec.Allocated || uint64(snapVer) != rec.SnapshotVersion || uint64(snapHor) != rec.SnapshotHorizon {
			t.Fatalf("folder native mismatch: got (%d,%v,%d,%d), json %+v", ver, alloc, snapVer, snapHor, rec)
		}
	}

	// Check tickets native columns against JSON (including exact nanosecond due).
	tRows, err := db.Query(`SELECT data, due, blob, writing FROM ` + pg1.tbl("tickets"))
	if err != nil {
		t.Fatal(err)
	}
	defer tRows.Close()
	for tRows.Next() {
		var raw []byte
		var due int64
		var blob string
		var writing bool
		if err := tRows.Scan(&raw, &due, &blob, &writing); err != nil {
			t.Fatal(err)
		}
		var tk Ticket
		if err := json.Unmarshal(raw, &tk); err != nil {
			t.Fatal(err)
		}
		if due != ticketDue(tk) || blob != tk.BlobID || writing != tk.Writing {
			t.Fatalf("ticket native mismatch: got (due=%d, blob=%q, writing=%v), want (due=%d, blob=%q, writing=%v)",
				due, blob, writing, ticketDue(tk), tk.BlobID, tk.Writing)
		}
	}

	// Check garbage native due against JSON.
	gRows, err := db.Query(`SELECT data, due FROM ` + pg1.tbl("garbage"))
	if err != nil {
		t.Fatal(err)
	}
	defer gRows.Close()
	for gRows.Next() {
		var raw []byte
		var due int64
		if err := gRows.Scan(&raw, &due); err != nil {
			t.Fatal(err)
		}
		var g Garbage
		if err := json.Unmarshal(raw, &g); err != nil {
			t.Fatal(err)
		}
		if due != garbageDue(g) {
			t.Fatalf("garbage due mismatch: got %d, want %d for %+v", due, garbageDue(g), g)
		}
	}

	// Expression indexes must be dropped and all native indexes must exist and be valid.
	var legacyIdx int
	if err := db.QueryRow(`SELECT COUNT(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
WHERE n.nspname=$1 AND c.relname IN ('files_version', 'files_blob', 'files_tombstone_blobs', 'files_tombstone_bare', 'files_tombstones')`, schema).Scan(&legacyIdx); err != nil {
		t.Fatal(err)
	}
	if legacyIdx != 0 {
		t.Fatalf("%d legacy expression indexes remained after v3 migration", legacyIdx)
	}

	for _, idxName := range []string{"files_v", "files_b", "files_tb", "files_tz", "tickets_due", "tickets_blob", "garbage_due"} {
		var valid bool
		if err := db.QueryRow(`SELECT i.indisvalid FROM pg_index i
JOIN pg_class c ON c.oid=i.indexrelid
JOIN pg_namespace n ON n.oid=c.relnamespace
WHERE n.nspname=$1 AND c.relname=$2`, schema, idxName).Scan(&valid); err != nil || !valid {
			t.Fatalf("native index %s valid=%v err=%v", idxName, valid, err)
		}
	}
}

func TestSQLiteMigrateV1ToV3(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "v1.sqlite")
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`CREATE TABLE folders (id TEXT PRIMARY KEY, owner TEXT NOT NULL, name TEXT NOT NULL DEFAULT '', live INTEGER NOT NULL DEFAULT 1, data BLOB NOT NULL)`,
		`CREATE TABLE grants (folder TEXT NOT NULL, principal TEXT NOT NULL, data BLOB NOT NULL, PRIMARY KEY(folder,principal))`,
		`CREATE INDEX grants_principal ON grants(principal,folder)`,
		`CREATE INDEX folders_owner ON folders(owner)`,
		`CREATE TABLE files (folder TEXT NOT NULL, path TEXT NOT NULL, data BLOB NOT NULL, PRIMARY KEY(folder,path))`,
		`CREATE TABLE tickets (id TEXT PRIMARY KEY, folder TEXT NOT NULL, data BLOB NOT NULL)`,
		`CREATE TABLE garbage (id TEXT PRIMARY KEY, folder TEXT NOT NULL, size INTEGER NOT NULL DEFAULT 0, writing INTEGER NOT NULL DEFAULT 0, data BLOB NOT NULL)`,
		`CREATE TABLE settings (id TEXT PRIMARY KEY, value BYTEA NOT NULL)`,
		`CREATE TABLE accounts (id TEXT PRIMARY KEY, data BLOB NOT NULL)`,
		`CREATE UNIQUE INDEX folder_names ON folders(owner, name) WHERE live<>0`,
		`CREATE INDEX tickets_folder ON tickets(folder,id)`,
		`CREATE INDEX tickets_path ON tickets(folder,json_extract(data,'$.PathID'))`,
		`CREATE INDEX garbage_folder ON garbage(folder,id)`,
		`CREATE INDEX files_version ON files(folder,json_extract(data,'$.Version'),path)`,
		`CREATE INDEX files_tombstones ON files(json_extract(data,'$.DeletedAt'),folder) WHERE json_extract(data,'$.Deleted')=1`,
		`CREATE INDEX files_blob ON files(folder,json_extract(data,'$.BlobID'))`,
	} {
		if _, err := rawDB.Exec(q); err != nil {
			rawDB.Close()
			t.Fatal(err)
		}
	}

	fid := randomID()
	baseTime := time.Date(2026, 12, 21, 5, 10, 20, 987654321, time.UTC)
	fRec := FolderRecord{
		AuthEpoch:       randomID(),
		Folder:          Folder{ID: fid, Owner: owner, Name: "migrated", Version: 3},
		Allocated:       true,
		SnapshotVersion: 2,
		SnapshotHorizon: 1,
	}
	fBytes, _ := json.Marshal(fRec)
	ownerRole, _ := json.Marshal(Owner)
	if _, err := rawDB.Exec(`INSERT INTO folders(id,owner,name,live,data) VALUES(?,?,?,1,?)`, fid, principalKey(owner), "migrated", fBytes); err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.Exec(`INSERT INTO grants(folder,principal,data) VALUES(?,?,?)`, fid, principalKey(owner), ownerRole); err != nil {
		t.Fatal(err)
	}
	rowLive := Row{FolderID: fid, PathID: fmt.Sprintf("%064x", 1), BlobID: randomID(), Version: 2, SealedSize: 12}
	rowTomb := Row{FolderID: fid, PathID: fmt.Sprintf("%064x", 2), BlobID: "", Version: 3, Deleted: true, DeletedAt: baseTime.UnixNano()}
	for _, r := range []Row{rowLive, rowTomb} {
		b, _ := json.Marshal(r)
		if _, err := rawDB.Exec(`INSERT INTO files(folder,path,data) VALUES(?,?,?)`, fid, r.PathID, b); err != nil {
			t.Fatal(err)
		}
	}
	tk := Ticket{ID: randomID(), FolderID: fid, BlobID: randomID(), PathID: fmt.Sprintf("%064x", 3), Principal: owner, Writing: true, Writer: "old", Lease: baseTime.Add(4 * time.Minute), Expires: baseTime.Add(2 * time.Minute)}
	tkBytes, _ := json.Marshal(tk)
	if _, err := rawDB.Exec(`INSERT INTO tickets(id,folder,data) VALUES(?,?,?)`, tk.ID, fid, tkBytes); err != nil {
		t.Fatal(err)
	}
	g := Garbage{FolderID: fid, BlobID: randomID(), Owner: owner, Size: 300, Writing: true, Writer: "old", Lease: baseTime.Add(6 * time.Minute)}
	gBytes, _ := json.Marshal(g)
	if _, err := rawDB.Exec(`INSERT INTO garbage(id,folder,size,writing,data) VALUES(?,?,?,1,?)`, fid+"/"+g.BlobID, fid, g.Size, gBytes); err != nil {
		t.Fatal(err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatal(err)
	}

	store, err := OpenSQLiteMetaStore(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLiteMetaStore v1->v3: %v", err)
	}
	defer store.Close()

	var schemaVal string
	if err := store.db.QueryRow(`SELECT CAST(value AS TEXT) FROM settings WHERE id='schema'`).Scan(&schemaVal); err != nil || schemaVal != "3" {
		t.Fatalf("sqlite schema = %q, err = %v; want 3", schemaVal, err)
	}

	var legacyCount int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name IN ('files_version','files_tombstones','files_blob')`).Scan(&legacyCount); err != nil || legacyCount != 0 {
		t.Fatalf("legacy sqlite indexes = %d, err = %v", legacyCount, err)
	}
	var nativeCount int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name IN ('files_v','files_b','files_tb','files_tz','tickets_due','tickets_blob','garbage_due')`).Scan(&nativeCount); err != nil || nativeCount != 7 {
		t.Fatalf("native sqlite indexes = %d, err = %v; want 7", nativeCount, err)
	}

	var gotDue int64
	var gotBlob string
	var gotWriting bool
	if err := store.db.QueryRow(`SELECT due, blob, writing FROM tickets WHERE id=?`, tk.ID).Scan(&gotDue, &gotBlob, &gotWriting); err != nil {
		t.Fatal(err)
	}
	if gotDue != ticketDue(tk) || gotBlob != tk.BlobID || gotWriting != tk.Writing {
		t.Fatalf("sqlite ticket native = (%d, %q, %v), want (%d, %q, %v)", gotDue, gotBlob, gotWriting, ticketDue(tk), tk.BlobID, tk.Writing)
	}

	var gotGDue int64
	if err := store.db.QueryRow(`SELECT due FROM garbage WHERE id=?`, fid+"/"+g.BlobID).Scan(&gotGDue); err != nil || gotGDue != garbageDue(g) {
		t.Fatalf("sqlite garbage due = %d, err = %v; want %d", gotGDue, err, garbageDue(g))
	}

	srv := NewServer(store, NewMemoryBlobStore())
	delta, err := srv.Changes(context.Background(), owner, fid, 1)
	if err != nil || len(delta.Rows) != 2 {
		t.Fatalf("Changes after sqlite v1->v3 migration: rows=%d err=%v", len(delta.Rows), err)
	}
}

func TestTicketDueStampingAndFolderInvalidation(t *testing.T) {
	s, m := testServer(t)
	// Use a synthetic past clock to verify invalidation uses Server's clock rather than wall time.
	base := time.Date(2022, 6, 15, 12, 0, 0, 555666777, time.UTC)
	clock := newReviewClock(base)
	s.Now = clock.now
	s.ReservationTTL = 5 * time.Minute

	ctx := context.Background()
	c := s.Client(owner)
	writer := Principal{Tenant: owner.Tenant, Subject: "writer"}
	limits := Limits{MaxTotalBytes: 1 << 20, MaxFileBytes: 1 << 20, MaxRows: 100}
	f, k := folderFor(t, c, limits)
	other, otherKey := folderFor(t, c, limits)
	if err := c.Grant(ctx, f.ID, writer, Writer); err != nil {
		t.Fatal(err)
	}
	if err := c.Grant(ctx, other.ID, writer, Writer); err != nil {
		t.Fatal(err)
	}

	wc := s.Client(writer)
	p1, _ := PathID(k, f.ID, "idle")
	idleTicket, err := wc.Reserve(ctx, f.ID, UploadRequest{PathID: p1, SealedSize: SealedSize(4)})
	if err != nil {
		t.Fatal(err)
	}
	pOther, _ := PathID(otherKey, other.ID, "untouched")
	otherTicket, err := wc.Reserve(ctx, other.ID, UploadRequest{PathID: pOther, SealedSize: SealedSize(4)})
	if err != nil {
		t.Fatal(err)
	}

	// Simulate another authority's in-flight writing ticket on f.
	p2, _ := PathID(k, f.ID, "leased")
	leasedTicket, err := wc.Reserve(ctx, f.ID, UploadRequest{PathID: p2, SealedSize: SealedSize(4)})
	if err != nil {
		t.Fatal(err)
	}
	leaseEnd := base.Add(10 * time.Minute)
	if err := m.Transaction(context.WithValue(ctx, scopeKey{}, Scope{Folder: f.ID, NoFiles: true, Tickets: []string{leasedTicket.ID}, Garbage: []string{}}), func(md *Metadata) error {
		tk := md.Tickets[leasedTicket.ID]
		tk.Writing = true
		tk.Writer = "other-authority"
		tk.Lease = leaseEnd
		md.Tickets[leasedTicket.ID] = tk
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	queryTicketNative := func(tid string) (due int64, blob string, writing bool) {
		t.Helper()
		switch st := m.(type) {
		case *PostgresMetaStore:
			if err := st.db.QueryRow(`SELECT due, blob, writing FROM `+st.tbl("tickets")+` WHERE id=$1`, tid).Scan(&due, &blob, &writing); err != nil {
				t.Fatal(err)
			}
		case *SQLiteMetaStore:
			if err := st.db.QueryRow(`SELECT due, blob, writing FROM tickets WHERE id=?`, tid).Scan(&due, &blob, &writing); err != nil {
				t.Fatal(err)
			}
		}
		return
	}

	due, blob, writing := queryTicketNative(idleTicket.ID)
	if due != idleTicket.Expires.UnixNano() || blob != idleTicket.BlobID || writing {
		t.Fatalf("idle ticket native = (%d, %q, %v), want (%d, %q, false)", due, blob, writing, idleTicket.Expires.UnixNano(), idleTicket.BlobID)
	}
	due, _, writing = queryTicketNative(leasedTicket.ID)
	if due != leaseEnd.UnixNano() || !writing {
		t.Fatalf("leased ticket native = (%d, %v), want (%d, true)", due, writing, leaseEnd.UnixNano())
	}

	// Advance clock by 1 minute and Revoke writer on f:
	// - idleTicket.due becomes revokeTime
	// - leasedTicket.due stays leaseEnd (writing=true and !deleted)
	// - otherTicket.due in other folder stays untouched
	revokeTime := base.Add(time.Minute)
	clock.set(revokeTime)
	if err := c.Revoke(ctx, f.ID, writer); err != nil {
		t.Fatal(err)
	}

	if got, _, _ := queryTicketNative(idleTicket.ID); got != revokeTime.UnixNano() {
		t.Fatalf("revoked idle ticket due = %d, want %d", got, revokeTime.UnixNano())
	}
	if got, _, _ := queryTicketNative(leasedTicket.ID); got != leaseEnd.UnixNano() {
		t.Fatalf("revoked leased writing ticket due = %d, want unchanged lease %d", got, leaseEnd.UnixNano())
	}
	if got, _, _ := queryTicketNative(otherTicket.ID); got != otherTicket.Expires.UnixNano() {
		t.Fatalf("unrelated folder ticket due = %d, want %d", got, otherTicket.Expires.UnixNano())
	}

	// Verify upload transition + cancellation sets garbage.due = 0 (not old streaming lease).
	pOwner, _ := PathID(otherKey, other.ID, "uploaded-then-cancelled")
	upTicket, err := c.Reserve(ctx, other.ID, UploadRequest{PathID: pOwner, SealedSize: SealedSize(3)})
	if err != nil {
		t.Fatal(err)
	}
	sealed := sealedBody(t, otherKey, other, pOwner, upTicket.BlobID, []byte("abc"))
	if err := c.Upload(ctx, other.ID, upTicket, bytes.NewReader(sealed)); err != nil {
		t.Fatal(err)
	}
	if got, _, w := queryTicketNative(upTicket.ID); w || got <= revokeTime.UnixNano() {
		t.Fatalf("acknowledged upload ticket native due=%d writing=%v", got, w)
	}
	if err := c.CancelUpload(ctx, other.ID, upTicket.ID); err != nil {
		t.Fatal(err)
	}
	var gDue int64
	gID := other.ID + "/" + upTicket.BlobID
	switch st := m.(type) {
	case *PostgresMetaStore:
		if err := st.db.QueryRow(`SELECT due FROM `+st.tbl("garbage")+` WHERE id=$1`, gID).Scan(&gDue); err != nil {
			t.Fatal(err)
		}
	case *SQLiteMetaStore:
		if err := st.db.QueryRow(`SELECT due FROM garbage WHERE id=?`, gID).Scan(&gDue); err != nil {
			t.Fatal(err)
		}
	}
	if gDue != 0 {
		t.Fatalf("cancelled uploaded ticket garbage due = %d, want 0", gDue)
	}

	// DeleteFolder on f stamps due = deleteTime even for writing=true tickets.
	deleteTime := base.Add(2 * time.Minute)
	clock.set(deleteTime)
	if err := c.DeleteFolder(ctx, f.ID); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := queryTicketNative(leasedTicket.ID); got != deleteTime.UnixNano() {
		t.Fatalf("deleted folder writing ticket due = %d, want %d", got, deleteTime.UnixNano())
	}
	_ = strings.TrimSpace
}
