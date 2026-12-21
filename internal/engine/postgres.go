package engine

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
)

// Advisory-lock classes. Folder is always taken before owner so two writers
// cannot deadlock on the same pair. lockMaintenance serializes schema setup.
// Background maintenance uses a lease row.
const (
	lockFolder      int32 = 1
	lockOwner       int32 = 2
	lockMaintenance int32 = 3
	// serializationAttempts bounds a write aborted with SQLSTATE 40001
	// (serialization failure) or 40P01 (deadlock). Each attempt discards the
	// transaction and reruns the callback on a fresh Metadata. The wait before
	// attempt n+1 is n*2ms plus a jitter in [0, n*2ms). Eight attempts therefore
	// wait at most about 2+4+…+14 = 56ms, twice that with jitter. Writes run at
	// READ COMMITTED behind advisory locks, so these retries are a safety net.
	serializationAttempts = 8
	// lockTimeout bounds a wait on another session's advisory lock. A frozen
	// holder cannot stall a writer longer than this.
	lockTimeout = 4 * time.Second
	// idleTxTimeout aborts a transaction that stops issuing statements, which
	// releases its locks. Callbacks may pause on blob IO; this stays above that.
	idleTxTimeout = 8 * time.Second
	// maintenanceLease is how long a garbage-collection pass owns the schema.
	// The holder renews it during the pass. A frozen holder stops blocking
	// once the lease expires. No pooled connection is held between renewals.
	maintenanceLease = 5 * time.Second
	// minPoolConns is one connection for LISTEN plus two for transactions.
	minPoolConns = 3
)

// PostgresMetaStore is a MetaStore backed by one Postgres schema. Several
// processes may open the same schema. The caller owns db and must open it with
// the pgx stdlib driver (driver name "pgx"). Close does not close db. The pool
// must allow at least three connections: one stays on LISTEN and two remain
// for transactions. Unlimited (MaxOpenConnections 0) is accepted. Garbage
// collection claims a lease row and does not hold a pooled connection.
// No method holds a pooled connection while acquiring another.
type PostgresMetaStore struct {
	db              *sql.DB
	schema          string
	channel         string
	holder          string
	wakes           *notifications
	cancel          context.CancelFunc
	stopped         chan struct{}
	key             FolderKey
	changesRowsRead func()
}

// notifyChannel is drivesync_ plus 16 hex chars of the schema hash. Postgres
// rejects channel names of 64 bytes or more, and a schema may be 63.
func notifyChannel(schema string) string {
	sum := sha256.Sum256([]byte(schema))
	return "drivesync_" + hex.EncodeToString(sum[:8])
}

// advisoryIdentity mixes the schema into an advisory-lock key so two schemas
// in one database do not share folder, owner, or maintenance locks.
func advisoryIdentity(schema, key string) string { return schema + "\x1f" + key }

func (*PostgresMetaStore) publishesNotifications() {}

func (s *PostgresMetaStore) Notifications() *Notifications { return s.wakes }

func validSchema(name string) bool {
	if name == "" || len(name) > 63 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if i == 0 {
			if c != '_' && (c < 'a' || c > 'z') {
				return false
			}
			continue
		}
		if c != '_' && (c < 'a' || c > 'z') && (c < '0' || c > '9') {
			return false
		}
	}
	return true
}

// OpenPostgresMetaStore creates schema when it is missing and starts the
// cross-process listener. An empty schema name uses "drivesync". schema must
// be a lowercase identifier. db must allow at least
// three connections. See PostgresMetaStore.
func OpenPostgresMetaStore(ctx context.Context, db *sql.DB, schema string) (*PostgresMetaStore, error) {
	if schema == "" {
		schema = "drivesync"
	}
	if !validSchema(schema) {
		return nil, fmt.Errorf("drivesync: schema %q must be a lowercase identifier", schema)
	}
	if db == nil {
		return nil, fmt.Errorf("drivesync: nil database")
	}
	// MaxOpenConnections of 0 means unlimited. One or two cannot hold the
	// LISTEN session and still run a transaction beside another request.
	if n := db.Stats().MaxOpenConnections; n > 0 && n < minPoolConns {
		return nil, fmt.Errorf("drivesync: postgres pool allows %d connections; OpenPostgresMetaStore needs at least 3 (one for LISTEN and two for transactions)", n)
	}
	listenCtx, cancel := context.WithCancel(context.Background())
	s := &PostgresMetaStore{
		db:      db,
		schema:  schema,
		channel: notifyChannel(schema),
		holder:  randomID(),
		wakes:   newNotifications(),
		cancel:  cancel,
		stopped: make(chan struct{}),
	}
	if err := s.initSchema(ctx); err != nil {
		cancel()
		return nil, err
	}
	go s.listen(listenCtx)
	return s, nil
}

func (s *PostgresMetaStore) initSchema(ctx context.Context) error {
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
		`CREATE TABLE IF NOT EXISTS ` + ident + `.folders (id TEXT PRIMARY KEY, owner TEXT NOT NULL, name TEXT NOT NULL DEFAULT '', live INTEGER NOT NULL DEFAULT 1, data BYTEA NOT NULL)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS folder_names ON ` + ident + `.folders (owner, name) WHERE live <> 0`,
		`CREATE TABLE IF NOT EXISTS ` + ident + `.grants (folder TEXT NOT NULL, principal TEXT NOT NULL, data BYTEA NOT NULL, PRIMARY KEY(folder, principal))`,
		`CREATE INDEX IF NOT EXISTS grants_principal ON ` + ident + `.grants(principal, folder)`,
		`CREATE INDEX IF NOT EXISTS folders_owner ON ` + ident + `.folders(owner)`,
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

	blob := s.fn("ds_file_blob") + "(data)"
	deleted := s.fn("ds_file_deleted") + "(data)"
	tombstones := s.tbl("files") + " (" + s.fn("ds_file_deleted_at") + "(data), folder, path) WHERE " + deleted
	for _, idx := range []struct{ name, definition string }{
		{"folders_deleted", s.tbl("folders") + " (id) WHERE live = 0"},
		{"files_tombstone_blobs", tombstones + " AND " + blob + " <> ''"},
		{"files_tombstone_bare", tombstones + " AND COALESCE(" + blob + ", '') = ''"},
	} {
		var invalid bool
		err := conn.QueryRowContext(ctx, `SELECT EXISTS(
   SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
   JOIN pg_namespace n ON n.oid=c.relnamespace
   WHERE n.nspname=$1 AND c.relname=$2 AND NOT i.indisvalid)`, s.schema, idx.name).Scan(&invalid)
		if err != nil {
			return err
		}
		if invalid {
			if _, err := conn.ExecContext(ctx, "DROP INDEX CONCURRENTLY "+s.tbl(idx.name)); err != nil {
				return err
			}
		}
		if _, err := conn.ExecContext(ctx, "CREATE INDEX CONCURRENTLY IF NOT EXISTS "+idx.name+" ON "+idx.definition); err != nil {
			return err
		}
	}
	_, err = conn.ExecContext(ctx, "DROP INDEX IF EXISTS "+s.tbl("files_tombstones"))
	return err
}

// A blocking advisory lock would hold a snapshot while waiting. A concurrent
// index build could then wait for that snapshot while holding the schema lock.
func (s *PostgresMetaStore) lockSchema(ctx context.Context, conn *sql.Conn) error {
	for {
		var locked bool
		err := conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1, hashtext($2))", lockMaintenance, s.schema).Scan(&locked)
		if err != nil || locked {
			return err
		}
		timer := time.NewTimer(25 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (s *PostgresMetaStore) creationKey() FolderKey { return s.key }

func (s *PostgresMetaStore) Close() error {
	s.cancel()
	<-s.stopped
	return nil
}

func (s *PostgresMetaStore) listen(ctx context.Context) {
	defer close(s.stopped)
	wake := false
	backoff := 50 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return
		}
		listened, err := s.listenOnce(ctx, wake)
		if ctx.Err() != nil {
			return
		}
		if listened {
			wake = true
		}
		_ = err
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < time.Second {
			backoff *= 2
		}
	}
}

// listenOnce holds one dedicated connection. wake is set after a previous
// session dropped, so a successful LISTEN then wakes every waiter once.
func (s *PostgresMetaStore) listenOnce(ctx context.Context, wake bool) (bool, error) {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	listened := false
	err = conn.Raw(func(dc any) error {
		std, ok := dc.(*stdlib.Conn)
		if !ok {
			return fmt.Errorf("drivesync: LISTEN requires the pgx stdlib driver, got %T", dc)
		}
		pg := std.Conn()
		if _, err := pg.Exec(ctx, "LISTEN "+s.channel); err != nil {
			return err
		}
		listened = true
		// The first connect wakes waiters too. A commit that landed before
		// LISTEN succeeded would otherwise sit until the wait deadline.
		// Reconnects pass wake=true and do the same.
		_ = wake
		s.wakes.wakeAll()
		for {
			n, err := pg.WaitForNotification(ctx)
			if err != nil {
				return err
			}
			if n != nil && n.Payload != "" {
				s.wakes.notify(n.Payload)
			}
		}
	})
	return listened, err
}

func (s *PostgresMetaStore) Transaction(ctx context.Context, fn func(*Metadata) error) error {
	var err error
	for attempt := 1; attempt <= serializationAttempts; attempt++ {
		err = s.transactionOnce(ctx, fn)
		if err == nil || !serializationFailure(err) {
			return err
		}
		if attempt == serializationAttempts || ctx.Err() != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		// attempt is the try that just failed, so the pause before the next
		// try is attempt*2ms plus jitter in [0, attempt*2ms).
		base := time.Duration(attempt) * 2 * time.Millisecond
		wait := base + time.Duration(rand.Int64N(int64(base)))
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return err
}

func serializationFailure(err error) bool {
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return pg.Code == "40001" || pg.Code == "40P01"
	}
	return false
}

func (s *PostgresMetaStore) setLocalLimits(ctx context.Context, tx sqlTx) error {
	// Indexes answer folder-scoped lookups. A seq scan would read other tenants.
	_, err := tx.ExecContext(ctx, "SELECT set_config('search_path',$1,true), set_config('enable_seqscan','off',true), set_config('lock_timeout','4s',true), set_config('idle_in_transaction_session_timeout','8s',true)", s.schema)
	return err
}

func (s *PostgresMetaStore) transactionOnce(ctx context.Context, fn func(*Metadata) error) error {
	scope, _ := ScopeFromContext(ctx)
	// Writes take the folder lock and then the owner lock before they read,
	// which is what keeps READ COMMITTED from losing a concurrent update.
	// Read-only snapshots stay repeatable. 40001 and 40P01 still retry.
	opts := &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	if scope.ReadOnly {
		opts = &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true}
	}
	tx, err := s.db.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	btx := boundTx{Tx: tx, dollar: true}
	if err = s.setLocalLimits(ctx, btx); err != nil {
		return err
	}
	if !scope.ReadOnly {
		role, err := s.lockScope(ctx, btx, scope)
		if err != nil {
			return err
		}
		if scope.Folder != "" && scope.Principal.valid() &&
			(role != Owner && role != Writer && role != Reader || scope.Write && role == Reader || scope.Owner && role != Owner) {
			return ErrDenied
		}
	}
	changed, err := persistScoped(ctx, btx, fn, true)
	if err != nil {
		return err
	}
	if scope.ReadOnly {
		return nil
	}
	for id := range changed {
		if _, err = tx.ExecContext(ctx, "SELECT pg_notify($1, $2)", s.channel, id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *PostgresMetaStore) advisory(ctx context.Context, tx sqlTx, class int32, key string) error {
	_, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1, hashtext($2))", class, advisoryIdentity(s.schema, key))
	return err
}

// lockScope takes the folder lock before reading its immutable owner and
// taking the owner lock. Creation locks only the caller's account.
func (s *PostgresMetaStore) lockScope(ctx context.Context, tx sqlTx, scope Scope) (Role, error) {
	if scope.Folder == "" {
		if scope.Principal.valid() {
			return "", s.advisory(ctx, tx, lockOwner, principalKey(scope.Principal))
		}
		return "", nil
	}
	if err := s.advisory(ctx, tx, lockFolder, scope.Folder); err != nil {
		return "", err
	}
	query := "SELECT f.owner"
	from := " FROM folders f CROSS JOIN LATERAL pg_advisory_xact_lock(2, hashtext($2 || f.owner))"
	args := []any{scope.Folder, advisoryIdentity(s.schema, "")}
	var owner string
	var roleData []byte
	dest := []any{&owner}
	if scope.Principal.valid() {
		query += ", g.data"
		from += " LEFT JOIN grants g ON g.folder=f.id AND g.principal=$3"
		args = append(args, principalKey(scope.Principal))
		dest = append(dest, &roleData)
	}
	err := tx.QueryRowContext(ctx, query+from+" WHERE f.id=$1", args...).Scan(dest...)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil || len(roleData) == 0 {
		return "", err
	}
	var role Role
	err = json.Unmarshal(roleData, &role)
	return role, err
}

// tryMaintenance claims a lease row for one GC or compaction pass and renews
// it until release. A frozen holder stops blocking after maintenanceLease.
// The claim is one short transaction; no pooled connection is held between
// renewals.
func (s *PostgresMetaStore) tryMaintenance(ctx context.Context) (func(), bool, error) {
	ok, err := s.claimMaintenance(ctx)
	if err != nil || !ok {
		return nil, false, err
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(maintenanceLease / 3)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				c, cancel := context.WithTimeout(context.Background(), time.Second)
				_, _ = s.claimMaintenance(c)
				cancel()
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			close(stop)
			<-done
			c, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			tx, err := s.db.BeginTx(c, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
			if err != nil {
				return
			}
			defer tx.Rollback()
			btx := boundTx{Tx: tx, dollar: true}
			if err = s.setLocalLimits(c, btx); err != nil {
				return
			}
			if _, err = btx.ExecContext(c, `UPDATE `+s.tbl("maintenance")+` SET expires=0 WHERE holder=$1`, s.holder); err != nil {
				return
			}
			_ = tx.Commit()
		})
	}, true, nil
}

func (s *PostgresMetaStore) claimMaintenance(ctx context.Context) (bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	btx := boundTx{Tx: tx, dollar: true}
	if err = s.setLocalLimits(ctx, btx); err != nil {
		return false, err
	}
	now := time.Now().UnixNano()
	exp := now + int64(maintenanceLease)
	res, err := btx.ExecContext(ctx, `INSERT INTO `+s.tbl("maintenance")+` AS m (id, holder, expires) VALUES (1, $1, $2)
ON CONFLICT (id) DO UPDATE SET holder=excluded.holder, expires=excluded.expires
WHERE m.expires < $3 OR m.holder = excluded.holder`, s.holder, exp, now)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	return n == 1, nil
}

func (s *PostgresMetaStore) tbl(name string) string { return `"` + s.schema + `".` + name }
func (s *PostgresMetaStore) fn(name string) string  { return `"` + s.schema + `".` + name }

type sqlRowQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (s *PostgresMetaStore) authorize(ctx context.Context, p Principal, id string, write bool, ticket, blob string, now time.Time) (Ticket, error) {
	t, err := s.authorizedTicket(ctx, s.db, p, id, write, ticket)
	if err != nil {
		return Ticket{}, err
	}
	if ticket != "" && !t.Expires.After(now) {
		return Ticket{}, ErrExpired
	}
	if blob != "" {
		ok, err := s.liveBlob(ctx, id, blob)
		if err != nil {
			return Ticket{}, err
		}
		if !ok {
			return Ticket{}, ErrDenied
		}
	}
	return t, nil
}

func (s *PostgresMetaStore) authorizedTicket(ctx context.Context, db sqlRowQuerier, p Principal, id string, write bool, ticket string) (Ticket, error) {
	if !p.valid() {
		return Ticket{}, ErrDenied
	}
	query := `SELECT g.data, COALESCE(t.data, 'null'), f.data FROM ` + s.tbl("grants") + ` g JOIN ` + s.tbl("folders") + ` f ON f.id=g.folder LEFT JOIN ` + s.tbl("tickets") + ` t ON t.id=$1 AND t.folder=g.folder WHERE g.folder=$2 AND g.principal=$3 AND f.live<>0`
	if ticket != "" {
		query += ` AND t.id IS NOT NULL`
	}
	var roleJSON, ticketJSON, folderJSON []byte
	err := db.QueryRowContext(ctx, query, ticket, id, principalKey(p)).Scan(&roleJSON, &ticketJSON, &folderJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return Ticket{}, ErrDenied
	}
	if err != nil {
		return Ticket{}, err
	}
	var role Role
	if err = json.Unmarshal(roleJSON, &role); err != nil {
		return Ticket{}, err
	}
	if role != Owner && role != Writer && role != Reader || write && role == Reader {
		return Ticket{}, ErrDenied
	}
	var t Ticket
	if ticket != "" {
		if err = json.Unmarshal(ticketJSON, &t); err != nil {
			return Ticket{}, err
		}
		var folder FolderRecord
		if err = json.Unmarshal(folderJSON, &folder); err != nil || t.AuthEpoch != folder.AuthEpoch || t.FolderID != id || t.Principal != p {
			return Ticket{}, ErrDenied
		}
	}
	return t, nil
}

// updateUploadTicket changes only publication state. The reservation's
// contribution to folder and owner counters stays the same, so the folder
// lock serializes this write with cancellation, revocation and maintenance.
func (s *PostgresMetaStore) updateUploadTicket(ctx context.Context, p Principal, id, tid string, update func(*Ticket) error) error {
	if !validID(tid) {
		return ErrDenied
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = s.setLocalLimits(ctx, tx); err != nil {
		return err
	}
	if err = s.advisory(ctx, tx, lockFolder, id); err != nil {
		return err
	}
	ticket, err := s.authorizedTicket(ctx, tx, p, id, true, tid)
	if err != nil {
		return err
	}
	before := ticket
	if err = update(&ticket); err != nil {
		return err
	}
	if ticket == before {
		return tx.Commit()
	}
	data, err := json.Marshal(ticket)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE "+s.tbl("tickets")+" SET data=$1,path=$2 WHERE id=$3 AND folder=$4", data, ticket.PathID, tid, id); err != nil {
		return err
	}
	return tx.Commit()
}

// readCommitTickets reads the grant, folder epoch and selected tickets in
// one snapshot. Commit still rechecks all of them under the write locks.
func (s *PostgresMetaStore) readCommitTickets(ctx context.Context, p Principal, id string, ids []string, fn func(*Metadata) error) error {
	if !p.valid() || !validID(id) {
		return ErrDenied
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var folderData, roleData, ticketsData []byte
	err := s.db.QueryRowContext(ctx, `
SELECT f.data, g.data, (
	SELECT jsonb_agg(convert_from(t.data,'UTF8')::jsonb)
	FROM `+s.tbl("tickets")+` t WHERE t.folder=f.id AND t.id=ANY($3)
)
FROM `+s.tbl("folders")+` f JOIN `+s.tbl("grants")+` g ON g.folder=f.id
WHERE f.id=$1 AND g.principal=$2 AND f.live<>0`, id, principalKey(p), ids).Scan(&folderData, &roleData, &ticketsData)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrDenied
	}
	if err != nil {
		return err
	}
	var f FolderRecord
	var role Role
	var tickets []Ticket
	if err := json.Unmarshal(folderData, &f); err != nil {
		return err
	}
	if err := json.Unmarshal(roleData, &role); err != nil {
		return err
	}
	if len(ticketsData) != 0 {
		if err := json.Unmarshal(ticketsData, &tickets); err != nil {
			return err
		}
	}
	f.Grants = map[string]Role{principalKey(p): role}
	m := newMetadata()
	m.Folders[id] = f
	for _, t := range tickets {
		m.Tickets[t.ID] = t
	}
	return fn(m)
}

func (s *PostgresMetaStore) liveBlob(ctx context.Context, folder, blob string) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM `+s.tbl("files")+` WHERE folder=$1 AND `+s.fn("ds_file_blob")+`(data)=$2 AND NOT `+s.fn("ds_file_deleted")+`(data) LIMIT 1`, folder, blob).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (s *PostgresMetaStore) readFolder(ctx context.Context, db sqlRowQuerier, p Principal, id string) (FolderRecord, Role, error) {
	if !p.valid() {
		return FolderRecord{}, "", ErrDenied
	}
	var folderJSON, roleJSON []byte
	err := db.QueryRowContext(ctx, `SELECT f.data, g.data FROM `+s.tbl("grants")+` g JOIN `+s.tbl("folders")+` f ON f.id=g.folder WHERE g.folder=$1 AND g.principal=$2`, id, principalKey(p)).Scan(&folderJSON, &roleJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return FolderRecord{}, "", ErrDenied
	}
	if err != nil {
		return FolderRecord{}, "", err
	}
	var role Role
	var folder FolderRecord
	if err = json.Unmarshal(roleJSON, &role); err != nil {
		return FolderRecord{}, "", err
	}
	if err = json.Unmarshal(folderJSON, &folder); err != nil {
		return FolderRecord{}, "", err
	}
	if folder.Deleted || (role != Owner && role != Writer && role != Reader) {
		return FolderRecord{}, "", ErrDenied
	}
	return folder, role, nil
}

func (s *PostgresMetaStore) getFolder(ctx context.Context, p Principal, id string) (Folder, error) {
	if !validID(id) {
		return Folder{}, ErrDenied
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	f, role, err := s.readFolder(ctx, s.db, p, id)
	if err != nil {
		return Folder{}, err
	}
	return postgresFolder(p, f, role), nil
}

func (s *PostgresMetaStore) folderVersion(ctx context.Context, p Principal, id string) (uint64, error) {
	folder, _, err := s.readFolder(ctx, s.db, p, id)
	return folder.Folder.Version, err
}

func (s *PostgresMetaStore) liveBlobs(ctx context.Context, p Principal, id string, blobs []string) error {
	if !p.valid() {
		return ErrDenied
	}
	if len(blobs) == 0 {
		_, _, err := s.readFolder(ctx, s.db, p, id)
		return err
	}
	missing := make(map[string]bool, len(blobs))
	for _, blob := range blobs {
		if !validID(blob) {
			return ErrDenied
		}
		missing[blob] = true
	}
	blob := s.fn("ds_file_blob") + "(files.data)"
	rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT `+blob+` FROM `+s.tbl("files")+` files
JOIN `+s.tbl("folders")+` f ON f.id=files.folder
JOIN `+s.tbl("grants")+` g ON g.folder=files.folder AND g.principal=$3
WHERE files.folder=$1 AND `+blob+`=ANY($2) AND NOT `+s.fn("ds_file_deleted")+`(files.data)
AND f.live<>0 AND g.data IN ('"owner"', '"writer"', '"reader"')`, id, blobs, principalKey(p))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var found string
		if err := rows.Scan(&found); err != nil {
			return err
		}
		delete(missing, found)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(missing) != 0 {
		return ErrDenied
	}
	return nil
}

func (s *PostgresMetaStore) changesPage(ctx context.Context, p Principal, id string, after, until uint64, page string) (Delta, error) {
	tx, err := s.readTx(ctx)
	if err != nil {
		return Delta{}, err
	}
	defer tx.Rollback()
	folder, _, err := s.readFolder(ctx, tx, p, id)
	if err != nil {
		return Delta{}, err
	}
	version := folder.Folder.Version
	if after > version {
		return Delta{}, ErrInvalid
	}
	if until == 0 {
		until = version
	}
	if until < after || until > version {
		return Delta{}, ErrInvalid
	}
	mode, err := pageMode(page, after, until, folder.Folder.Horizon)
	if err != nil {
		return Delta{}, err
	}
	// Caught up incrementally: no row can have a version in (after, until].
	// Reading the folder's files here made an idle pull cost the whole tree.
	if !mode.full && mode.path == "" && after >= until {
		return Delta{Version: until, Horizon: mode.horizon}, nil
	}
	query := s.incrementalChangesSQL()
	args := []any{id, after, until, mode.version, mode.path}
	if mode.full {
		query = `SELECT data FROM ` + s.tbl("files") + ` WHERE folder=$1 AND path>$2 ORDER BY path LIMIT 513`
		args = []any{id, mode.path}
	}
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return Delta{}, err
	}
	defer rows.Close()
	out := Delta{Version: until, Horizon: mode.horizon, Full: mode.full}
	for rows.Next() {
		var data []byte
		var row Row
		if err = rows.Scan(&data); err != nil {
			return Delta{}, err
		}
		if err = json.Unmarshal(data, &row); err != nil {
			return Delta{}, err
		}
		if len(out.Rows) == 512 {
			out.Next = mode.next(out.Rows[len(out.Rows)-1])
			break
		}
		out.Rows = append(out.Rows, row)
	}
	if err = rows.Err(); err != nil {
		return Delta{}, err
	}
	rows.Close()
	if s.changesRowsRead != nil {
		s.changesRowsRead()
	}
	return out, nil
}

func (s *PostgresMetaStore) incrementalChangesSQL() string {
	ver := s.fn("ds_file_version") + "(data)"
	return `SELECT data FROM ` + s.tbl("files") + ` WHERE folder=$1 AND ` + ver + `>$2 AND ` + ver + `<=$3 AND (` + ver + `, path)>($4,$5) ORDER BY ` + ver + `, path LIMIT 513`
}

func (s *PostgresMetaStore) listFolders(ctx context.Context, p Principal) ([]Folder, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	// Stale statistics would seq-scan grants and grow with other tenants'
	// folders. The principal index answers this lookup.
	tx, err := s.readTx(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `
SELECT f.data, g.data
FROM `+s.tbl("grants")+` g
JOIN `+s.tbl("folders")+` f ON f.id = g.folder
WHERE g.principal = $1
ORDER BY f.id`, principalKey(p))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Folder{}
	for rows.Next() {
		var folderData, roleData []byte
		if err = rows.Scan(&folderData, &roleData); err != nil {
			return nil, err
		}
		var f FolderRecord
		var role Role
		if err = json.Unmarshal(folderData, &f); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(roleData, &role); err != nil {
			return nil, err
		}
		if f.Deleted {
			continue
		}
		if p == f.Folder.Owner {
			role = Owner
		}
		if role != Owner && role != Writer && role != Reader {
			continue
		}
		out = append(out, postgresFolder(p, f, role))
	}
	return out, rows.Err()
}

func postgresFolder(p Principal, f FolderRecord, role Role) Folder {
	v := f.Folder
	u := f.FileUsage
	extra := f.TransferUsage
	u.Bytes = sat(u.Bytes, extra.Bytes)
	u.Reserved, u.ReservedFiles, u.ReservedRows, u.GarbageRows = extra.Reserved, extra.ReservedFiles, extra.ReservedRows, extra.GarbageRows
	v.Usage = u
	v.Role = role
	if p == v.Owner {
		v.Role = Owner
	}
	return v
}

func (s *PostgresMetaStore) readTx(ctx context.Context) (*sql.Tx, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	btx := boundTx{Tx: tx, dollar: true}
	if err = s.setLocalLimits(ctx, btx); err != nil {
		tx.Rollback()
		return nil, err
	}
	return tx, nil
}

// deleteGarbageBatch settles blobs the provider already confirmed absent.
// The folder lock prevents a concurrent transfer or allocation change while
// checking publications and updating charges. Allocated folders keep their
// fixed owner charge, so settlement needs no account lock there.
func (s *PostgresMetaStore) deleteGarbageBatch(ctx context.Context, folder string, ids []string, live func(string) bool) error {
	if len(ids) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = s.setLocalLimits(ctx, tx); err != nil {
		return err
	}
	if err = s.advisory(ctx, tx, lockFolder, folder); err != nil {
		return err
	}
	kept := make([]string, 0, len(ids))
	for _, id := range ids {
		if live == nil || !live(id) {
			kept = append(kept, id)
		}
	}
	if len(kept) == 0 {
		return nil
	}

	var folderData []byte
	var key string
	var locked sql.NullString
	err = tx.QueryRowContext(ctx, `
SELECT data, owner, CASE WHEN NOT COALESCE((convert_from(data,'UTF8')::jsonb->>'Allocated')::boolean, false)
	THEN pg_advisory_xact_lock(2, hashtext($2 || owner))::text END
FROM folders WHERE id=$1`, folder, advisoryIdentity(s.schema, "")).Scan(&folderData, &key, &locked)
	if err != nil {
		return err
	}
	var f FolderRecord
	if err = json.Unmarshal(folderData, &f); err != nil {
		return err
	}
	var removedBytes, removedRows int64
	for start := 0; start < len(kept); start += 256 {
		rows, err := tx.QueryContext(ctx, "DELETE FROM garbage WHERE folder=$1 AND id=ANY($2) RETURNING size", folder, kept[start:min(start+256, len(kept))])
		if err != nil {
			return err
		}
		for rows.Next() {
			var size int64
			if err = rows.Scan(&size); err != nil {
				rows.Close()
				return err
			}
			removedBytes = sat(removedBytes, size)
			removedRows++
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
	}
	if removedRows == 0 {
		return tx.Commit()
	}
	f.TransferUsage.Bytes = max(0, f.TransferUsage.Bytes-removedBytes)
	f.TransferUsage.GarbageRows = max(0, f.TransferUsage.GarbageRows-removedRows)
	body, err := json.Marshal(f)
	if err != nil {
		return err
	}
	update := "UPDATE folders SET data=$2 WHERE id=$1"
	args := []any{folder, body}
	if !f.Allocated {
		// A new statement sees the latest account after acquiring its lock.
		var acctData []byte
		var acct Account
		err = tx.QueryRowContext(ctx, "SELECT data FROM accounts WHERE id=$1", key).Scan(&acctData)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if len(acctData) > 0 {
			if err := json.Unmarshal(acctData, &acct); err != nil {
				return err
			}
		}
		acct.Bytes = max(0, acct.Bytes-removedBytes)
		acct.Rows = max(0, acct.Rows-removedRows)
		account, err := json.Marshal(acct)
		if err != nil {
			return err
		}
		update = "WITH settled AS (" + update + " RETURNING id) " +
			"INSERT INTO accounts(id,data) SELECT $3,$4 FROM settled ON CONFLICT(id) DO UPDATE SET data=excluded.data"
		args = append(args, key, account)
	}
	if _, err = tx.ExecContext(ctx, update, args...); err != nil {
		return err
	}
	return tx.Commit()
}
