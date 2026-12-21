package engine

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func timeUnixNano(ts time.Time) int64 {
	if ts.IsZero() || !ts.After(time.Unix(0, 0)) {
		return 0
	}
	return ts.UnixNano()
}

func ticketDue(t Ticket) int64 {
	if t.Writing {
		return timeUnixNano(t.Lease)
	}
	return timeUnixNano(t.Expires)
}

func garbageDue(g Garbage) int64 {
	if !g.Writing && g.Writer != directWriter {
		return 0
	}
	return timeUnixNano(g.Lease)
}

func scopeNowUnixNano(scope Scope) int64 {
	if !scope.Now.IsZero() {
		return scope.Now.UnixNano()
	}
	return time.Now().UnixNano()
}

func tableColumnPrefix(aliasOrData string) (prefix, dataCol string) {
	switch {
	case aliasOrData == "" || aliasOrData == "data":
		return "", "data"
	case strings.HasSuffix(aliasOrData, ".data"):
		return strings.TrimSuffix(aliasOrData, "data"), aliasOrData
	default:
		p := strings.TrimSuffix(aliasOrData, ".") + "."
		return p, p + "data"
	}
}

func applyFileDialect(d *pageDialect, native bool, fn func(string) string) {
	d.native = native
	if native {
		d.version = "version"
		d.deleted = "deleted"
		d.blob = "blob"
		d.bareBlob = "blob"
		d.deletedAt = "deleted_at"
		d.versionOf = func(col string) string { p, _ := tableColumnPrefix(col); return p + "version" }
		d.blobOf = func(col string) string { p, _ := tableColumnPrefix(col); return p + "blob" }
		d.deletedOf = func(col string) string { p, _ := tableColumnPrefix(col); return p + "deleted" }
		return
	}
	d.version = fn("ds_file_version") + "(data)"
	d.deleted = fn("ds_file_deleted") + "(data)"
	d.blob = fn("ds_file_blob") + "(data)"
	d.bareBlob = "COALESCE(" + fn("ds_file_blob") + "(data), '')"
	d.deletedAt = fn("ds_file_deleted_at") + "(data)"
	d.versionOf = func(col string) string {
		_, dataCol := tableColumnPrefix(col)
		return fn("ds_file_version") + "(" + dataCol + ")"
	}
	d.blobOf = func(col string) string {
		_, dataCol := tableColumnPrefix(col)
		return fn("ds_file_blob") + "(" + dataCol + ")"
	}
	d.deletedOf = func(col string) string {
		_, dataCol := tableColumnPrefix(col)
		return fn("ds_file_deleted") + "(" + dataCol + ")"
	}
}

func pgErrorCode(err error) string {
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return pg.Code
	}
	return ""
}

func isLockRetryable(err error) bool {
	code := pgErrorCode(err)
	return code == "55P03" || code == "40P01" || code == "40001"
}

// tryBootSchemaV3 checks settings in one auto-commit read and skips all DDL and
// schema locking once the schema has reached v3.
func (s *PostgresMetaStore) tryBootSchemaV3(ctx context.Context) (bool, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT id, value FROM "+s.tbl("settings")+" WHERE id IN ('schema', 'creation_key')")
	if err != nil {
		if code := pgErrorCode(err); code == "42P01" || code == "3F000" {
			return false, nil
		}
		return false, err
	}
	var schemaVer int
	var gotKey []byte
	for rows.Next() {
		var id string
		var val []byte
		if err := rows.Scan(&id, &val); err != nil {
			rows.Close()
			return false, err
		}
		switch id {
		case "schema":
			schemaVer, _ = strconv.Atoi(strings.TrimSpace(string(val)))
		case "creation_key":
			gotKey = val
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return false, err
	}
	rows.Close()
	if schemaVer < 3 {
		return false, nil
	}
	if len(gotKey) == len(s.key) {
		copy(s.key[:], gotKey)
		s.native.Store(true)
		return true, nil
	}
	if len(gotKey) != 0 {
		return false, ErrInvalid
	}
	key, err := s.ensureCreationKeyAuto(ctx)
	if err != nil {
		return false, err
	}
	s.key = key
	s.native.Store(true)
	return true, nil
}

func (s *PostgresMetaStore) ensureCreationKeyAuto(ctx context.Context) (FolderKey, error) {
	key := NewFolderKey()
	tbl := s.tbl("settings")
	if _, err := s.db.ExecContext(ctx, "INSERT INTO "+tbl+" (id, value) VALUES ('creation_key', $1) ON CONFLICT DO NOTHING", key[:]); err != nil {
		return FolderKey{}, err
	}
	var value []byte
	if err := s.db.QueryRowContext(ctx, "SELECT value FROM "+tbl+" WHERE id='creation_key'").Scan(&value); err != nil {
		return FolderKey{}, err
	}
	if len(value) != len(key) {
		return FolderKey{}, ErrInvalid
	}
	copy(key[:], value)
	return key, nil
}

func (s *PostgresMetaStore) refreshSchema(ctx context.Context) {
	c, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var val []byte
	if err := s.db.QueryRowContext(c, "SELECT value FROM "+s.tbl("settings")+" WHERE id='schema'").Scan(&val); err == nil {
		if v, err := strconv.Atoi(strings.TrimSpace(string(val))); err == nil && v >= 3 {
			s.native.Store(true)
		}
	}
}

func (s *PostgresMetaStore) execShortDDL(ctx context.Context, conn *sql.Conn, queries ...string) error {
	backoff := 25 * time.Millisecond
	for {
		err := func() error {
			tx, err := conn.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			defer tx.Rollback()
			if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1, hashtext($2))", lockMaintenance, s.schema); err != nil {
				return err
			}
			if _, err = tx.ExecContext(ctx, "SET LOCAL lock_timeout = '2s'"); err != nil {
				return err
			}
			for _, q := range queries {
				if _, err = tx.ExecContext(ctx, q); err != nil {
					return err
				}
			}
			return tx.Commit()
		}()
		if err == nil {
			return nil
		}
		if !isLockRetryable(err) || ctx.Err() != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if backoff < 250*time.Millisecond {
			backoff *= 2
		}
	}
}

func (s *PostgresMetaStore) ensureConcurrentIndex(ctx context.Context, conn *sql.Conn, name, definition string) error {
	var invalid bool
	err := conn.QueryRowContext(ctx, `SELECT EXISTS(
   SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
   JOIN pg_namespace n ON n.oid=c.relnamespace
   WHERE n.nspname=$1 AND c.relname=$2 AND NOT i.indisvalid)`, s.schema, name).Scan(&invalid)
	if err != nil {
		return err
	}
	if invalid {
		if _, err := conn.ExecContext(ctx, "DROP INDEX CONCURRENTLY "+s.tbl(name)); err != nil {
			return err
		}
	}
	_, err = conn.ExecContext(ctx, "CREATE INDEX CONCURRENTLY IF NOT EXISTS "+name+" ON "+definition)
	return err
}

func (s *PostgresMetaStore) pgRelationExists(ctx context.Context, conn *sql.Conn, relname string) (bool, error) {
	var exists bool
	err := conn.QueryRowContext(ctx, `SELECT EXISTS(
		SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
		WHERE n.nspname=$1 AND c.relname=$2)`, s.schema, relname).Scan(&exists)
	return exists, err
}

func (s *PostgresMetaStore) initSchema(ctx context.Context) error {
	if ok, err := s.tryBootSchemaV3(ctx); err != nil || ok {
		return err
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	// Keep startup serialized across the nontransactional index builds as well.
	if err = s.lockSchema(ctx, conn); err != nil {
		// The server may have granted the lock just as the caller cancelled.
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return err
	}
	defer func() {
		release, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if _, err := conn.ExecContext(release, "SELECT pg_advisory_unlock($1, hashtext($2))", lockMaintenance, s.schema); err != nil {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}()

	hasFolders, err := s.pgRelationExists(ctx, conn, "folders")
	if err != nil {
		return err
	}
	if !hasFolders {
		return s.initFreshSchemaV3(ctx, conn)
	}

	hasSettings, err := s.pgRelationExists(ctx, conn, "settings")
	if err != nil {
		return err
	}
	schemaVer := 1
	if hasSettings {
		var raw []byte
		err := conn.QueryRowContext(ctx, "SELECT value FROM "+s.tbl("settings")+" WHERE id='schema'").Scan(&raw)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if len(raw) > 0 {
			if v, convErr := strconv.Atoi(strings.TrimSpace(string(raw))); convErr == nil && v > 0 {
				schemaVer = v
			}
		}
	}

	if schemaVer >= 3 {
		key, err := s.ensureCreationKeyAuto(ctx)
		if err != nil {
			return err
		}
		s.key = key
		s.native.Store(true)
		return nil
	}
	if schemaVer == 2 {
		key, err := s.ensureCreationKeyAuto(ctx)
		if err != nil {
			return err
		}
		s.key = key
		s.native.Store(false)
		return nil
	}

	return s.migratePostgresV1ToV2(ctx, conn)
}

func (s *PostgresMetaStore) initFreshSchemaV3(ctx context.Context, conn *sql.Conn) error {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1, hashtext($2))", lockMaintenance, s.schema); err != nil {
		return err
	}
	ident := `"` + s.schema + `"`
	ddl := []string{
		`CREATE SCHEMA IF NOT EXISTS ` + ident,
		`CREATE TABLE ` + ident + `.folders (id TEXT PRIMARY KEY, owner TEXT NOT NULL, name TEXT NOT NULL DEFAULT '', live INTEGER NOT NULL DEFAULT 1, data BYTEA NOT NULL, version BIGINT, allocated BOOLEAN, snapshot_version BIGINT, snapshot_horizon BIGINT)`,
		`CREATE UNIQUE INDEX folder_names ON ` + ident + `.folders (owner, name) WHERE live <> 0`,
		`CREATE INDEX folders_owner ON ` + ident + `.folders(owner)`,
		`CREATE INDEX folders_deleted ON ` + ident + `.folders (id) WHERE live = 0`,
		`CREATE TABLE ` + ident + `.grants (folder TEXT NOT NULL, principal TEXT NOT NULL, data BYTEA NOT NULL, PRIMARY KEY(folder, principal))`,
		`CREATE INDEX grants_principal ON ` + ident + `.grants(principal, folder)`,
		`CREATE TABLE ` + ident + `.files (folder TEXT NOT NULL, path TEXT NOT NULL, data BYTEA NOT NULL, version BIGINT, blob TEXT, deleted BOOLEAN, deleted_at BIGINT, PRIMARY KEY(folder, path))`,
		`CREATE INDEX files_v ON ` + ident + `.files (folder, version, path)`,
		`CREATE INDEX files_b ON ` + ident + `.files (folder, blob)`,
		`CREATE INDEX files_tb ON ` + ident + `.files (deleted_at, folder, path) WHERE deleted AND blob <> ''`,
		`CREATE INDEX files_tz ON ` + ident + `.files (deleted_at, folder, path) WHERE deleted AND blob = ''`,
		`CREATE TABLE ` + ident + `.tickets (id TEXT PRIMARY KEY, folder TEXT NOT NULL, data BYTEA NOT NULL, path TEXT NOT NULL DEFAULT '', due BIGINT, blob TEXT, writing BOOLEAN)`,
		`CREATE INDEX tickets_folder_path ON ` + ident + `.tickets(folder, path)`,
		`CREATE INDEX tickets_folder ON ` + ident + `.tickets(folder, id)`,
		`CREATE INDEX tickets_due ON ` + ident + `.tickets(due, id)`,
		`CREATE INDEX tickets_blob ON ` + ident + `.tickets(folder, blob)`,
		`CREATE TABLE ` + ident + `.garbage (id TEXT PRIMARY KEY, folder TEXT NOT NULL, size BIGINT NOT NULL DEFAULT 0, writing INTEGER NOT NULL DEFAULT 0, data BYTEA NOT NULL, due BIGINT)`,
		`CREATE INDEX garbage_folder ON ` + ident + `.garbage(folder, id)`,
		`CREATE INDEX garbage_due ON ` + ident + `.garbage(due, id)`,
		`CREATE TABLE ` + ident + `.accounts (id TEXT PRIMARY KEY, data BYTEA NOT NULL)`,
		`CREATE TABLE ` + ident + `.settings (id TEXT PRIMARY KEY, value BYTEA NOT NULL)`,
		`CREATE TABLE ` + ident + `.maintenance (id INTEGER PRIMARY KEY, holder TEXT NOT NULL, expires BIGINT NOT NULL)`,
		`INSERT INTO ` + ident + `.settings (id, value) VALUES ('schema', '3')`,
	}
	for _, q := range ddl {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	s.key, err = loadCreationKey(ctx, boundTx{Tx: tx, dollar: true}, s.tbl("settings"))
	if err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	s.native.Store(true)
	s.filesMigrated.Store(true)
	return nil
}

func (s *PostgresMetaStore) migratePostgresV1ToV2(ctx context.Context, conn *sql.Conn) error {
	ident := `"` + s.schema + `"`
	// Ensure baseline v1 objects exist before adding v2 columns and triggers.
	baseline := []string{
		`CREATE TABLE IF NOT EXISTS ` + ident + `.grants (folder TEXT NOT NULL, principal TEXT NOT NULL, data BYTEA NOT NULL, PRIMARY KEY(folder, principal))`,
		`CREATE INDEX IF NOT EXISTS grants_principal ON ` + ident + `.grants(principal, folder)`,
		`CREATE INDEX IF NOT EXISTS folders_owner ON ` + ident + `.folders(owner)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS folder_names ON ` + ident + `.folders (owner, name) WHERE live <> 0`,
		`CREATE TABLE IF NOT EXISTS ` + ident + `.files (folder TEXT NOT NULL, path TEXT NOT NULL, data BYTEA NOT NULL, PRIMARY KEY(folder, path))`,
		`CREATE OR REPLACE FUNCTION ` + ident + `.ds_file_version(data bytea) RETURNS bigint LANGUAGE sql IMMUTABLE AS $$ SELECT NULLIF(convert_from(data, 'UTF8')::jsonb->>'Version', '')::bigint $$`,
		`CREATE OR REPLACE FUNCTION ` + ident + `.ds_file_blob(data bytea) RETURNS text LANGUAGE sql IMMUTABLE AS $$ SELECT convert_from(data, 'UTF8')::jsonb->>'BlobID' $$`,
		`CREATE OR REPLACE FUNCTION ` + ident + `.ds_file_deleted(data bytea) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$ SELECT COALESCE((convert_from(data, 'UTF8')::jsonb->>'Deleted') = 'true', false) $$`,
		`CREATE OR REPLACE FUNCTION ` + ident + `.ds_file_deleted_at(data bytea) RETURNS bigint LANGUAGE sql IMMUTABLE AS $$ SELECT COALESCE(NULLIF(convert_from(data, 'UTF8')::jsonb->>'DeletedAt', '')::bigint, 0) $$`,
		`CREATE INDEX IF NOT EXISTS files_version ON ` + ident + `.files (folder, ` + ident + `.ds_file_version(data), path)`,
		`CREATE INDEX IF NOT EXISTS files_blob ON ` + ident + `.files (folder, ` + ident + `.ds_file_blob(data))`,
		`CREATE TABLE IF NOT EXISTS ` + ident + `.tickets (id TEXT PRIMARY KEY, folder TEXT NOT NULL, data BYTEA NOT NULL)`,
		`ALTER TABLE ` + ident + `.tickets ADD COLUMN IF NOT EXISTS path TEXT NOT NULL DEFAULT ''`,
		`CREATE INDEX IF NOT EXISTS tickets_folder_path ON ` + ident + `.tickets(folder, path)`,
		`CREATE INDEX IF NOT EXISTS tickets_folder ON ` + ident + `.tickets(folder, id)`,
		`CREATE TABLE IF NOT EXISTS ` + ident + `.garbage (id TEXT PRIMARY KEY, folder TEXT NOT NULL, size BIGINT NOT NULL DEFAULT 0, writing INTEGER NOT NULL DEFAULT 0, data BYTEA NOT NULL)`,
		`CREATE INDEX IF NOT EXISTS garbage_folder ON ` + ident + `.garbage(folder, id)`,
		`CREATE TABLE IF NOT EXISTS ` + ident + `.accounts (id TEXT PRIMARY KEY, data BYTEA NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS ` + ident + `.settings (id TEXT PRIMARY KEY, value BYTEA NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS ` + ident + `.maintenance (id INTEGER PRIMARY KEY, holder TEXT NOT NULL, expires BIGINT NOT NULL)`,
	}
	for _, query := range baseline {
		if err := s.execShortDDL(ctx, conn, query); err != nil {
			return err
		}
	}

	// Keep each table's trigger replacements atomic.
	groups := [][]string{
		// 1. Nullable ADD COLUMN IF NOT EXISTS (metadata-only).
		{`ALTER TABLE ` + ident + `.files ADD COLUMN IF NOT EXISTS version BIGINT, ADD COLUMN IF NOT EXISTS blob TEXT, ADD COLUMN IF NOT EXISTS deleted BOOLEAN, ADD COLUMN IF NOT EXISTS deleted_at BIGINT`},
		{`ALTER TABLE ` + ident + `.folders ADD COLUMN IF NOT EXISTS version BIGINT, ADD COLUMN IF NOT EXISTS allocated BOOLEAN, ADD COLUMN IF NOT EXISTS snapshot_version BIGINT, ADD COLUMN IF NOT EXISTS snapshot_horizon BIGINT`},
		{`ALTER TABLE ` + ident + `.tickets ADD COLUMN IF NOT EXISTS due BIGINT, ADD COLUMN IF NOT EXISTS blob TEXT, ADD COLUMN IF NOT EXISTS writing BOOLEAN`},
		{`ALTER TABLE ` + ident + `.garbage ADD COLUMN IF NOT EXISTS due BIGINT`},
		// 2. Compatibility trigger functions and triggers for v0.5.8 mixed-version writers.
		{
			`CREATE OR REPLACE FUNCTION ` + ident + `.ds_ts_ns(s text) RETURNS bigint LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
  sec bigint;
BEGIN
  IF s IS NULL OR s = '' THEN
    RETURN 0;
  END IF;
  sec := EXTRACT(EPOCH FROM regexp_replace(s, '\.[0-9]+', '')::timestamptz)::bigint;
  IF sec < 0 THEN
    RETURN 0;
  END IF;
  RETURN sec * 1000000000 + left(rpad(COALESCE(substring(s FROM '\.([0-9]+)'), ''), 9, '0'), 9)::bigint;
END
$$`,
		},
		{
			`CREATE OR REPLACE FUNCTION ` + ident + `.ds_files_native() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  NEW.version := COALESCE(` + ident + `.ds_file_version(NEW.data), 0);
  NEW.blob := COALESCE(` + ident + `.ds_file_blob(NEW.data), '');
  NEW.deleted := ` + ident + `.ds_file_deleted(NEW.data);
  NEW.deleted_at := ` + ident + `.ds_file_deleted_at(NEW.data);
  RETURN NEW;
END
$$`,
			`DROP TRIGGER IF EXISTS files_native_ins ON ` + ident + `.files`,
			`CREATE TRIGGER files_native_ins BEFORE INSERT ON ` + ident + `.files FOR EACH ROW WHEN (NEW.version IS NULL) EXECUTE FUNCTION ` + ident + `.ds_files_native()`,
			`DROP TRIGGER IF EXISTS files_native_upd ON ` + ident + `.files`,
			`CREATE TRIGGER files_native_upd BEFORE UPDATE ON ` + ident + `.files FOR EACH ROW WHEN (NEW.data IS DISTINCT FROM OLD.data AND NEW.version IS NOT DISTINCT FROM OLD.version) EXECUTE FUNCTION ` + ident + `.ds_files_native()`,
		},
		{
			`CREATE OR REPLACE FUNCTION ` + ident + `.ds_folders_native() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  j jsonb := convert_from(NEW.data, 'UTF8')::jsonb;
BEGIN
  NEW.version := COALESCE(NULLIF(j #>> '{Folder,Version}', '')::bigint, 0);
  NEW.allocated := COALESCE((j->>'Allocated') = 'true', false);
  NEW.snapshot_version := COALESCE(NULLIF(j->>'SnapshotVersion', '')::bigint, COALESCE(NEW.snapshot_version, 0));
  NEW.snapshot_horizon := COALESCE(NULLIF(j->>'SnapshotHorizon', '')::bigint, COALESCE(NEW.snapshot_horizon, 0));
  RETURN NEW;
END
$$`,
			`DROP TRIGGER IF EXISTS folders_native_ins ON ` + ident + `.folders`,
			`CREATE TRIGGER folders_native_ins BEFORE INSERT ON ` + ident + `.folders FOR EACH ROW WHEN (NEW.version IS NULL) EXECUTE FUNCTION ` + ident + `.ds_folders_native()`,
			`DROP TRIGGER IF EXISTS folders_native_upd ON ` + ident + `.folders`,
			`CREATE TRIGGER folders_native_upd BEFORE UPDATE ON ` + ident + `.folders FOR EACH ROW WHEN (NEW.data IS DISTINCT FROM OLD.data AND NEW.version IS NOT DISTINCT FROM OLD.version AND NEW.allocated IS NOT DISTINCT FROM OLD.allocated AND NEW.snapshot_version IS NOT DISTINCT FROM OLD.snapshot_version AND NEW.snapshot_horizon IS NOT DISTINCT FROM OLD.snapshot_horizon) EXECUTE FUNCTION ` + ident + `.ds_folders_native()`,
		},
		{
			`CREATE OR REPLACE FUNCTION ` + ident + `.ds_tickets_native() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  j jsonb := convert_from(NEW.data, 'UTF8')::jsonb;
  w boolean := COALESCE((j->>'Writing') = 'true', false);
BEGIN
  NEW.writing := w;
  NEW.blob := COALESCE(j->>'BlobID', '');
  IF w THEN
    NEW.due := ` + ident + `.ds_ts_ns(j->>'Lease');
  ELSE
    NEW.due := ` + ident + `.ds_ts_ns(j->>'Expires');
  END IF;
  RETURN NEW;
END
$$`,
			`DROP TRIGGER IF EXISTS tickets_native_ins ON ` + ident + `.tickets`,
			`CREATE TRIGGER tickets_native_ins BEFORE INSERT ON ` + ident + `.tickets FOR EACH ROW WHEN (NEW.due IS NULL) EXECUTE FUNCTION ` + ident + `.ds_tickets_native()`,
			`DROP TRIGGER IF EXISTS tickets_native_upd ON ` + ident + `.tickets`,
			`CREATE TRIGGER tickets_native_upd BEFORE UPDATE ON ` + ident + `.tickets FOR EACH ROW WHEN (NEW.data IS DISTINCT FROM OLD.data AND NEW.due IS NOT DISTINCT FROM OLD.due AND NEW.writing IS NOT DISTINCT FROM OLD.writing) EXECUTE FUNCTION ` + ident + `.ds_tickets_native()`,
		},
		{
			`CREATE OR REPLACE FUNCTION ` + ident + `.ds_garbage_native() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  j jsonb := convert_from(NEW.data, 'UTF8')::jsonb;
BEGIN
  IF COALESCE((j->>'Writing') = 'true', false) OR COALESCE(j->>'Writer', '') = 'direct' THEN
    NEW.due := ` + ident + `.ds_ts_ns(j->>'Lease');
  ELSE
    NEW.due := 0;
  END IF;
  RETURN NEW;
END
$$`,
			`DROP TRIGGER IF EXISTS garbage_native_ins ON ` + ident + `.garbage`,
			`CREATE TRIGGER garbage_native_ins BEFORE INSERT ON ` + ident + `.garbage FOR EACH ROW WHEN (NEW.due IS NULL) EXECUTE FUNCTION ` + ident + `.ds_garbage_native()`,
			`DROP TRIGGER IF EXISTS garbage_native_upd ON ` + ident + `.garbage`,
			`CREATE TRIGGER garbage_native_upd BEFORE UPDATE ON ` + ident + `.garbage FOR EACH ROW WHEN (NEW.data IS DISTINCT FROM OLD.data AND NEW.due IS NOT DISTINCT FROM OLD.due) EXECUTE FUNCTION ` + ident + `.ds_garbage_native()`,
		},
		// 3. Backfill small tables in one UPDATE each.
		{
			`UPDATE ` + ident + `.folders SET
  version = COALESCE(NULLIF(convert_from(data, 'UTF8')::jsonb #>> '{Folder,Version}', '')::bigint, 0),
  allocated = COALESCE((convert_from(data, 'UTF8')::jsonb->>'Allocated') = 'true', false),
  snapshot_version = COALESCE(NULLIF(convert_from(data, 'UTF8')::jsonb->>'SnapshotVersion', '')::bigint, COALESCE(snapshot_version, 0)),
  snapshot_horizon = COALESCE(NULLIF(convert_from(data, 'UTF8')::jsonb->>'SnapshotHorizon', '')::bigint, COALESCE(snapshot_horizon, 0))
WHERE version IS NULL`,
		},
		{
			`UPDATE ` + ident + `.tickets SET
  writing = COALESCE((convert_from(data, 'UTF8')::jsonb->>'Writing') = 'true', false),
  blob = COALESCE(convert_from(data, 'UTF8')::jsonb->>'BlobID', ''),
  due = CASE
    WHEN COALESCE((convert_from(data, 'UTF8')::jsonb->>'Writing') = 'true', false)
      THEN ` + ident + `.ds_ts_ns(convert_from(data, 'UTF8')::jsonb->>'Lease')
    ELSE ` + ident + `.ds_ts_ns(convert_from(data, 'UTF8')::jsonb->>'Expires')
  END
WHERE due IS NULL`,
		},
		{
			`UPDATE ` + ident + `.garbage SET
  due = CASE
    WHEN COALESCE((convert_from(data, 'UTF8')::jsonb->>'Writing') = 'true', false)
      OR COALESCE(convert_from(data, 'UTF8')::jsonb->>'Writer', '') = 'direct'
      THEN ` + ident + `.ds_ts_ns(convert_from(data, 'UTF8')::jsonb->>'Lease')
    ELSE 0
  END
WHERE due IS NULL`,
		},
	}
	for _, group := range groups {
		if err := s.execShortDDL(ctx, conn, group...); err != nil {
			return err
		}
	}

	// 4. CONCURRENTLY build small-table indexes (and v1 tombstone expression indexes while at v2).
	blob := s.fn("ds_file_blob") + "(data)"
	deleted := s.fn("ds_file_deleted") + "(data)"
	tombstones := s.tbl("files") + " (" + s.fn("ds_file_deleted_at") + "(data), folder, path) WHERE " + deleted
	for _, idx := range []struct{ name, definition string }{
		{"folders_deleted", s.tbl("folders") + " (id) WHERE live = 0"},
		{"tickets_due", s.tbl("tickets") + " (due, id)"},
		{"tickets_blob", s.tbl("tickets") + " (folder, blob)"},
		{"garbage_due", s.tbl("garbage") + " (due, id)"},
		{"files_tombstone_blobs", tombstones + " AND " + blob + " <> ''"},
		{"files_tombstone_bare", tombstones + " AND COALESCE(" + blob + ", '') = ''"},
	} {
		if err := s.ensureConcurrentIndex(ctx, conn, idx.name, idx.definition); err != nil {
			return err
		}
	}
	if _, err := conn.ExecContext(ctx, "DROP INDEX CONCURRENTLY IF EXISTS "+s.tbl("files_tombstones")); err != nil {
		return err
	}

	// 5. Ensure creation_key and advance schema=2.
	key, err := s.ensureCreationKeyAuto(ctx)
	if err != nil {
		return err
	}
	s.key = key
	if err := s.execShortDDL(ctx, conn, `INSERT INTO `+ident+`.settings (id, value) VALUES ('schema', '2') ON CONFLICT (id) DO UPDATE SET value = excluded.value`); err != nil {
		return err
	}
	s.native.Store(false)
	return nil
}

// migrateFiles runs the background v2 -> v3 migration under the maintenance lease.
func (s *PostgresMetaStore) migrateFiles(phase, ctx context.Context) error {
	if s.filesMigrated.Load() {
		return nil
	}
	if !s.native.Load() {
		backfillSQL := `UPDATE ` + s.tbl("files") + ` SET
  version = COALESCE(` + s.fn("ds_file_version") + `(data), 0),
  blob = COALESCE(` + s.fn("ds_file_blob") + `(data), ''),
  deleted = ` + s.fn("ds_file_deleted") + `(data),
  deleted_at = ` + s.fn("ds_file_deleted_at") + `(data)
WHERE (folder, path) IN (
  SELECT folder, path FROM ` + s.tbl("files") + ` WHERE version IS NULL LIMIT 2000
) AND version IS NULL`
		progressed := false
		for {
			if phase.Err() != nil {
				return errPhaseOver
			}
			res, err := s.db.ExecContext(phase, backfillSQL)
			if err != nil {
				if phase.Err() != nil && progressed {
					return errPhaseOver
				}
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			if n > 0 {
				progressed = true
				continue
			}
			var remaining bool
			if err := s.db.QueryRowContext(phase, `SELECT EXISTS(SELECT 1 FROM `+s.tbl("files")+` WHERE version IS NULL)`).Scan(&remaining); err != nil {
				if phase.Err() != nil && progressed {
					return errPhaseOver
				}
				return err
			}
			if !remaining {
				break
			}
		}

		// Outside the phase budget, build the four native files indexes one at a time
		// on a dedicated connection owned by this lease holder.
		conn, err := s.db.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		for _, idx := range []struct{ name, definition string }{
			{"files_v", s.tbl("files") + " (folder, version, path)"},
			{"files_b", s.tbl("files") + " (folder, blob)"},
			{"files_tb", s.tbl("files") + " (deleted_at, folder, path) WHERE deleted AND blob <> ''"},
			{"files_tz", s.tbl("files") + " (deleted_at, folder, path) WHERE deleted AND blob = ''"},
		} {
			if err := s.ensureConcurrentIndex(ctx, conn, idx.name, idx.definition); err != nil {
				return err
			}
		}

		var remaining bool
		if err := conn.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM `+s.tbl("files")+` WHERE version IS NULL)`).Scan(&remaining); err != nil {
			return err
		}
		if remaining {
			return nil
		}

		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO `+s.tbl("settings")+` (id, value) VALUES ('schema', '3') ON CONFLICT (id) DO UPDATE SET value = excluded.value`)
		if err == nil {
			_, err = tx.ExecContext(ctx, "SELECT pg_notify($1, '!schema')", s.channel)
		}
		if err == nil {
			err = tx.Commit()
		} else {
			_ = tx.Rollback()
		}
		if err != nil {
			return err
		}
		s.native.Store(true)
	}

	var legacyExists bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(
		SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
		WHERE n.nspname=$1 AND c.relname IN ('files_version', 'files_blob', 'files_tombstone_blobs', 'files_tombstone_bare', 'files_tombstones'))`, s.schema).Scan(&legacyExists)
	if err != nil {
		return err
	}
	if !legacyExists {
		s.filesMigrated.Store(true)
		return nil
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	for _, legacy := range []string{"files_version", "files_blob", "files_tombstone_blobs", "files_tombstone_bare", "files_tombstones"} {
		if _, err := conn.ExecContext(ctx, "DROP INDEX CONCURRENTLY IF EXISTS "+s.tbl(legacy)); err != nil {
			return err
		}
	}
	s.filesMigrated.Store(true)
	return nil
}

func (s *Server) migrateFiles(phase, ctx context.Context, d *deletePass) error {
	pg, ok := s.Meta.(*PostgresMetaStore)
	if !ok {
		return nil
	}
	return pg.migrateFiles(phase, ctx)
}

func initSQLiteSchema(db *sql.DB) error {
	for _, pragma := range []string{
		// Default cache is 2MiB and autocheckpoint is 1000 pages. A garbage backlog
		// larger than that misses the cache and checkpoints mid-pass, so time per
		// row grows with the table. 16MiB and a 40MiB WAL threshold keep one pass linear.
		"PRAGMA journal_mode=WAL", "PRAGMA busy_timeout=10000", "PRAGMA synchronous=FULL",
		"PRAGMA cache_size=-16384", "PRAGMA wal_autocheckpoint=10000",
	} {
		if _, err := db.Exec(pragma); err != nil {
			return err
		}
	}

	var hasSettings int
	if err := db.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='settings'").Scan(&hasSettings); err != nil {
		return err
	}
	if hasSettings > 0 {
		var raw []byte
		err := db.QueryRow("SELECT value FROM settings WHERE id='schema'").Scan(&raw)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if v, convErr := strconv.Atoi(strings.TrimSpace(string(raw))); convErr == nil && v >= 3 {
			return nil
		}
	}

	var hasFolders int
	if err := db.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='folders'").Scan(&hasFolders); err != nil {
		return err
	}

	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if hasFolders == 0 {
		for _, q := range []string{
			`CREATE TABLE folders (id TEXT PRIMARY KEY, owner TEXT NOT NULL, name TEXT NOT NULL DEFAULT '', live INTEGER NOT NULL DEFAULT 1, data BLOB NOT NULL, version BIGINT, allocated BOOLEAN, snapshot_version BIGINT, snapshot_horizon BIGINT)`,
			`CREATE UNIQUE INDEX folder_names ON folders(owner, name) WHERE live<>0`,
			`CREATE INDEX folders_owner ON folders(owner)`,
			`CREATE INDEX folders_deleted ON folders(id) WHERE live=0`,
			`CREATE TABLE grants (folder TEXT NOT NULL, principal TEXT NOT NULL, data BLOB NOT NULL, PRIMARY KEY(folder,principal))`,
			`CREATE INDEX grants_principal ON grants(principal,folder)`,
			`CREATE TABLE files (folder TEXT NOT NULL, path TEXT NOT NULL, data BLOB NOT NULL, version BIGINT, blob TEXT, deleted BOOLEAN, deleted_at BIGINT, PRIMARY KEY(folder,path))`,
			`CREATE INDEX files_v ON files(folder, version, path)`,
			`CREATE INDEX files_b ON files(folder, blob)`,
			`CREATE INDEX files_tb ON files(deleted_at, folder, path) WHERE deleted AND blob <> ''`,
			`CREATE INDEX files_tz ON files(deleted_at, folder, path) WHERE deleted AND blob = ''`,
			`CREATE TABLE tickets (id TEXT PRIMARY KEY, folder TEXT NOT NULL, data BLOB NOT NULL, due BIGINT, blob TEXT, writing BOOLEAN)`,
			`CREATE INDEX tickets_folder ON tickets(folder,id)`,
			`CREATE INDEX tickets_path ON tickets(folder,json_extract(data,'$.PathID'))`,
			`CREATE INDEX tickets_due ON tickets(due, id)`,
			`CREATE INDEX tickets_blob ON tickets(folder, blob)`,
			`CREATE TABLE garbage (id TEXT PRIMARY KEY, folder TEXT NOT NULL, size INTEGER NOT NULL DEFAULT 0, writing INTEGER NOT NULL DEFAULT 0, data BLOB NOT NULL, due BIGINT)`,
			`CREATE INDEX garbage_folder ON garbage(folder,id)`,
			`CREATE INDEX garbage_due ON garbage(due, id)`,
			`CREATE TABLE IF NOT EXISTS settings (id TEXT PRIMARY KEY, value BYTEA NOT NULL)`,
			`CREATE TABLE accounts (id TEXT PRIMARY KEY, data BLOB NOT NULL)`,
			`INSERT INTO settings (id, value) VALUES ('schema', '3') ON CONFLICT(id) DO UPDATE SET value=excluded.value`,
		} {
			if _, err := tx.Exec(q); err != nil {
				return err
			}
		}
		return tx.Commit()
	}

	// Migrate an existing v1 SQLite database to v3 in one transaction.
	for _, q := range []string{
		`CREATE TABLE IF NOT EXISTS grants (folder TEXT NOT NULL, principal TEXT NOT NULL, data BLOB NOT NULL, PRIMARY KEY(folder,principal))`,
		`CREATE INDEX IF NOT EXISTS grants_principal ON grants(principal,folder)`,
		`CREATE INDEX IF NOT EXISTS folders_owner ON folders(owner)`,
		`CREATE TABLE IF NOT EXISTS files (folder TEXT NOT NULL, path TEXT NOT NULL, data BLOB NOT NULL, PRIMARY KEY(folder,path))`,
		`CREATE TABLE IF NOT EXISTS tickets (id TEXT PRIMARY KEY, folder TEXT NOT NULL, data BLOB NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS garbage (id TEXT PRIMARY KEY, folder TEXT NOT NULL, size INTEGER NOT NULL DEFAULT 0, writing INTEGER NOT NULL DEFAULT 0, data BLOB NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS settings (id TEXT PRIMARY KEY, value BYTEA NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS accounts (id TEXT PRIMARY KEY, data BLOB NOT NULL)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS folder_names ON folders(owner, name) WHERE live<>0`,
		`CREATE INDEX IF NOT EXISTS tickets_folder ON tickets(folder,id)`,
		`CREATE INDEX IF NOT EXISTS tickets_path ON tickets(folder,json_extract(data,'$.PathID'))`,
		`CREATE INDEX IF NOT EXISTS garbage_folder ON garbage(folder,id)`,
	} {
		if _, err := tx.Exec(q); err != nil {
			return err
		}
	}
	addCol := func(q string) (bool, error) {
		_, err := tx.Exec(q)
		if err != nil {
			if strings.Contains(strings.ToLower(err.Error()), "duplicate column") {
				return false, nil
			}
			return false, err
		}
		return true, nil
	}
	if _, err := addCol(`ALTER TABLE garbage ADD COLUMN size INTEGER NOT NULL DEFAULT 0`); err != nil {
		return err
	}
	if added, err := addCol(`ALTER TABLE garbage ADD COLUMN writing INTEGER NOT NULL DEFAULT 0`); err != nil {
		return err
	} else if added {
		if _, err := tx.Exec(`UPDATE garbage SET writing=1 WHERE json_extract(data,'$.Writing')=1`); err != nil {
			return err
		}
	}
	for _, col := range []string{
		`ALTER TABLE files ADD COLUMN version BIGINT`,
		`ALTER TABLE files ADD COLUMN blob TEXT`,
		`ALTER TABLE files ADD COLUMN deleted BOOLEAN`,
		`ALTER TABLE files ADD COLUMN deleted_at BIGINT`,
		`ALTER TABLE folders ADD COLUMN version BIGINT`,
		`ALTER TABLE folders ADD COLUMN allocated BOOLEAN`,
		`ALTER TABLE folders ADD COLUMN snapshot_version BIGINT`,
		`ALTER TABLE folders ADD COLUMN snapshot_horizon BIGINT`,
		`ALTER TABLE tickets ADD COLUMN due BIGINT`,
		`ALTER TABLE tickets ADD COLUMN blob TEXT`,
		`ALTER TABLE tickets ADD COLUMN writing BOOLEAN`,
		`ALTER TABLE garbage ADD COLUMN due BIGINT`,
	} {
		if _, err := addCol(col); err != nil {
			return err
		}
	}

	if _, err := tx.Exec(`UPDATE folders SET
		version = COALESCE(json_extract(data,'$.Folder.Version'), 0),
		allocated = COALESCE(json_extract(data,'$.Allocated'), 0),
		snapshot_version = COALESCE(json_extract(data,'$.SnapshotVersion'), COALESCE(snapshot_version, 0)),
		snapshot_horizon = COALESCE(json_extract(data,'$.SnapshotHorizon'), COALESCE(snapshot_horizon, 0))`); err != nil {
		return err
	}
	if _, err := tx.Exec(`UPDATE files SET
		version = COALESCE(json_extract(data,'$.Version'), 0),
		blob = COALESCE(json_extract(data,'$.BlobID'), ''),
		deleted = COALESCE(json_extract(data,'$.Deleted'), 0),
		deleted_at = COALESCE(json_extract(data,'$.DeletedAt'), 0)`); err != nil {
		return err
	}

	if err := backfillSQLiteTicketsAndGarbage(tx); err != nil {
		return err
	}

	for _, q := range []string{
		`CREATE INDEX IF NOT EXISTS folders_deleted ON folders(id) WHERE live=0`,
		`CREATE INDEX IF NOT EXISTS files_v ON files(folder, version, path)`,
		`CREATE INDEX IF NOT EXISTS files_b ON files(folder, blob)`,
		`CREATE INDEX IF NOT EXISTS files_tb ON files(deleted_at, folder, path) WHERE deleted AND blob <> ''`,
		`CREATE INDEX IF NOT EXISTS files_tz ON files(deleted_at, folder, path) WHERE deleted AND blob = ''`,
		`CREATE INDEX IF NOT EXISTS tickets_due ON tickets(due, id)`,
		`CREATE INDEX IF NOT EXISTS tickets_blob ON tickets(folder, blob)`,
		`CREATE INDEX IF NOT EXISTS garbage_due ON garbage(due, id)`,
		`DROP INDEX IF EXISTS files_version`,
		`DROP INDEX IF EXISTS files_tombstones`,
		`DROP INDEX IF EXISTS files_blob`,
		`INSERT INTO settings (id, value) VALUES ('schema', '3') ON CONFLICT(id) DO UPDATE SET value=excluded.value`,
	} {
		if _, err := tx.Exec(q); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func backfillSQLiteTicketsAndGarbage(tx *sql.Tx) error {
	type ticketUpdate struct {
		id      string
		due     int64
		blob    string
		writing bool
	}
	rows, err := tx.Query("SELECT id, data FROM tickets")
	if err != nil {
		return err
	}
	var tickets []ticketUpdate
	for rows.Next() {
		var id string
		var data []byte
		if err := rows.Scan(&id, &data); err != nil {
			rows.Close()
			return err
		}
		var t Ticket
		if err := json.Unmarshal(data, &t); err != nil {
			rows.Close()
			return err
		}
		tickets = append(tickets, ticketUpdate{id: id, due: ticketDue(t), blob: t.BlobID, writing: t.Writing})
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	if len(tickets) > 0 {
		stmt, err := tx.Prepare("UPDATE tickets SET due=?, blob=?, writing=? WHERE id=?")
		if err != nil {
			return err
		}
		for _, u := range tickets {
			if _, err := stmt.Exec(u.due, u.blob, u.writing, u.id); err != nil {
				stmt.Close()
				return err
			}
		}
		stmt.Close()
	}

	type garbageUpdate struct {
		id  string
		due int64
	}
	gRows, err := tx.Query("SELECT id, data FROM garbage")
	if err != nil {
		return err
	}
	var garbage []garbageUpdate
	for gRows.Next() {
		var id string
		var data []byte
		if err := gRows.Scan(&id, &data); err != nil {
			gRows.Close()
			return err
		}
		var g Garbage
		if err := json.Unmarshal(data, &g); err != nil {
			gRows.Close()
			return err
		}
		garbage = append(garbage, garbageUpdate{id: id, due: garbageDue(g)})
	}
	if err := gRows.Err(); err != nil {
		gRows.Close()
		return err
	}
	gRows.Close()
	if len(garbage) > 0 {
		stmt, err := tx.Prepare("UPDATE garbage SET due=? WHERE id=?")
		if err != nil {
			return err
		}
		for _, u := range garbage {
			if _, err := stmt.Exec(u.due, u.id); err != nil {
				stmt.Close()
				return err
			}
		}
		stmt.Close()
	}
	return nil
}
