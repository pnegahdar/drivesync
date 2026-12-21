package engine

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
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
	lockSnapshot    int32 = 4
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
	native          atomic.Bool
	filesMigrated   atomic.Bool
	changesRowsRead func()
}

func (s *PostgresMetaStore) isNative() bool { return s.native.Load() }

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
	backoff := 50 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return
		}
		listened, err := s.listenOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		_ = err
		if listened {
			backoff = 50 * time.Millisecond
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if !listened && backoff < time.Second {
			backoff *= 2
		}
	}
}

const listenReconcileChunk = 10_000

// listenOnce holds one dedicated connection and reconciles watched folders
// across any listener gap without waking unchanged folders.
func (s *PostgresMetaStore) listenOnce(ctx context.Context) (bool, error) {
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
		gen := s.wakes.bumpGen()
		defer s.wakes.bumpGen()
		ids := s.wakes.watchedIDs()
		if gen > 1 || len(ids) > 0 {
			for start := 0; start < len(ids); start += listenReconcileChunk {
				chunk := ids[start:min(start+listenReconcileChunk, len(ids))]
				rows, err := pg.Query(ctx, `SELECT id, COALESCE(version, 0), live FROM `+s.tbl("folders")+` WHERE id = ANY($1)`, chunk)
				if err != nil {
					return err
				}
				type folderState struct {
					version uint64
					live    int
				}
				found := make(map[string]folderState, len(chunk))
				for rows.Next() {
					var id string
					var st folderState
					if err := rows.Scan(&id, &st.version, &st.live); err != nil {
						rows.Close()
						return err
					}
					found[id] = st
				}
				err = rows.Err()
				rows.Close()
				if err != nil {
					return err
				}
				s.wakes.mu.Lock()
				for _, id := range chunk {
					w := s.wakes.folders[id]
					if w == nil {
						continue
					}
					st, ok := found[id]
					if !ok || st.live == 0 {
						w.notify(id, 0)
					} else if st.version > w.version {
						w.version = st.version
						w.notify(id, st.version)
					}
				}
				s.wakes.mu.Unlock()
			}
		}
		for {
			n, err := pg.WaitForNotification(ctx)
			if err != nil {
				return err
			}
			if n == nil || n.Payload == "" {
				continue
			}
			id, version, control := parseNotifyPayload(n.Payload)
			if control {
				s.onControlNotify(ctx, id)
				continue
			}
			if id != "" {
				s.wakes.notify(id, version)
			}
		}
	})
	return listened, err
}

func (s *PostgresMetaStore) onControlNotify(ctx context.Context, payload string) {
	if payload == "!schema" {
		s.refreshSchema(ctx)
	}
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

// Reuse the session holding the snapshot advisory lock. A build must
// never wait for a second connection, even with the minimum pool size.
type snapshotSession struct{ store *PostgresMetaStore }

func (s *PostgresMetaStore) beginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error) {
	if conn, ok := ctx.Value(snapshotSession{s}).(*sql.Conn); ok {
		return conn.BeginTx(ctx, opts)
	}
	return s.db.BeginTx(ctx, opts)
}

func (s *PostgresMetaStore) transactionOnce(ctx context.Context, fn func(*Metadata) error) error {
	scope, _ := ScopeFromContext(ctx)
	// Writes take the folder lock before reading, and lock an owner account
	// only when touched, which keeps READ COMMITTED from losing a concurrent
	// update. Read-only snapshots stay repeatable. 40001 and 40P01 still retry.
	opts := &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	if scope.ReadOnly {
		opts = &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true}
	}
	tx, err := s.beginTx(ctx, opts)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	btx := boundTx{Tx: tx, dollar: true, native: s.isNative()}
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
		if scope.Folder != "" && scope.Principal.valid() {
			ctx = context.WithValue(ctx, lockedRoleKey{}, role)
		}
		lockedOwner := ""
		if scope.Folder == "" && scope.Principal.valid() {
			lockedOwner = principalKey(scope.Principal)
		}
		txCtx := ctx
		ctx = context.WithValue(ctx, accountLockKey{}, func(key string) error {
			if key == lockedOwner {
				return nil
			}
			return s.advisory(txCtx, btx, lockOwner, key)
		})
	}
	changed, err := persistScoped(ctx, btx, fn, true)
	if err != nil {
		return err
	}
	if scope.ReadOnly {
		return nil
	}
	for id, v := range changed {
		if _, err = tx.ExecContext(ctx, "SELECT pg_notify($1, $2)", s.channel, formatNotifyPayload(id, v)); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	// Invalidate local readers before returning, even if LISTEN is behind.
	for _, v := range changed {
		if v == 0 {
			s.wakes.authChanges.Add(1)
			break
		}
	}
	return nil
}

func (s *PostgresMetaStore) advisory(ctx context.Context, tx sqlTx, class int32, key string) error {
	_, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1, hashtext($2))", class, advisoryIdentity(s.schema, key))
	return err
}

// lockScope takes the folder lock and reads its owner and the caller's grant.
// Creation locks only the caller's account.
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
	from := " FROM folders f"
	args := []any{scope.Folder}
	var owner string
	var roleData []byte
	dest := []any{&owner}
	if scope.Principal.valid() {
		query += ", g.data"
		from += " LEFT JOIN grants g ON g.folder=f.id AND g.principal=$2"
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

func (s *PostgresMetaStore) folderQuotaOwner(ctx context.Context, p Principal, id string) (Principal, bool, error) {
	if !p.valid() || !validID(id) {
		return Principal{}, false, nil
	}
	var ownerKey string
	var allocated bool
	var roleData []byte
	err := s.db.QueryRowContext(ctx, `SELECT f.owner, COALESCE(f.allocated, false), g.data FROM `+s.tbl("folders")+` f JOIN `+s.tbl("grants")+` g ON g.folder=f.id WHERE f.id=$1 AND g.principal=$2 AND f.live<>0`, id, principalKey(p)).Scan(&ownerKey, &allocated, &roleData)
	if err != nil || allocated {
		return Principal{}, false, nil
	}
	var role Role
	if json.Unmarshal(roleData, &role) != nil || (role != Owner && role != Writer) {
		return Principal{}, false, nil
	}
	var owner Principal
	if json.Unmarshal([]byte(ownerKey), &owner) != nil {
		return Principal{}, false, nil
	}
	return owner, true, nil
}

type maintenanceLeaseKey struct{}

func maintenanceLeaseFor(ctx context.Context) time.Duration {
	if d, ok := ctx.Value(maintenanceLeaseKey{}).(time.Duration); ok && d > 0 {
		return d
	}
	return maintenanceLease
}

// tryMaintenance claims a lease row for one GC or compaction pass and renews
// it until release. A frozen holder stops blocking after maintenanceLease, and
// losing or failing to renew the lease past maintenanceLease cancels the
// returned context. The claim is one short transaction; no pooled connection is
// held between renewals.
func (s *PostgresMetaStore) tryMaintenance(ctx context.Context) (context.Context, func(), bool, error) {
	lease := maintenanceLeaseFor(ctx)
	until, ok, err := s.claimMaintenance(ctx, lease)
	if err != nil || !ok {
		return nil, nil, false, err
	}
	mctx, cancelLease := context.WithCancel(ctx)
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(max(time.Millisecond, lease/3))
		defer tick.Stop()
		deadline := time.NewTimer(time.Until(until))
		defer deadline.Stop()
		for {
			select {
			case <-stop:
				return
			case <-mctx.Done():
				return
			case <-deadline.C:
				cancelLease()
				return
			case <-tick.C:
				renewDeadline := time.Now().Add(min(time.Second, lease))
				if until.Before(renewDeadline) {
					renewDeadline = until
				}
				c, cancel := context.WithDeadline(mctx, renewDeadline)
				next, claimed, err := s.claimMaintenance(c, lease)
				cancel()
				if err == nil && !claimed {
					cancelLease()
					return
				}
				if err == nil && claimed {
					until = next
					if !deadline.Stop() {
						select {
						case <-deadline.C:
						default:
						}
					}
					deadline.Reset(time.Until(until))
				} else if !time.Now().Before(until) {
					cancelLease()
					return
				}
			}
		}
	}()
	var once sync.Once
	return mctx, func() {
		once.Do(func() {
			close(stop)
			<-done
			cancelLease()
			c, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			tx, err := s.db.BeginTx(c, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
			if err != nil {
				return
			}
			defer tx.Rollback()
			btx := boundTx{Tx: tx, dollar: true, native: s.isNative()}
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

func (s *PostgresMetaStore) claimMaintenance(ctx context.Context, lease time.Duration) (time.Time, bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return time.Time{}, false, err
	}
	defer tx.Rollback()
	btx := boundTx{Tx: tx, dollar: true, native: s.isNative()}
	if err = s.setLocalLimits(ctx, btx); err != nil {
		return time.Time{}, false, err
	}
	now := time.Now()
	exp := now.Add(lease)
	res, err := btx.ExecContext(ctx, `INSERT INTO `+s.tbl("maintenance")+` AS m (id, holder, expires) VALUES (1, $1, $2)
ON CONFLICT (id) DO UPDATE SET holder=excluded.holder, expires=excluded.expires
WHERE m.expires < $3 OR m.holder = excluded.holder`, s.holder, exp.UnixNano(), now.UnixNano())
	if err != nil {
		return time.Time{}, false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return time.Time{}, false, err
	}
	if err = tx.Commit(); err != nil {
		return time.Time{}, false, err
	}
	return exp, n == 1, nil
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
	if _, err = tx.ExecContext(ctx, "UPDATE "+s.tbl("tickets")+" SET data=$1,path=$2,due=$3,blob=$4,writing=$5 WHERE id=$6 AND folder=$7", data, ticket.PathID, ticketDue(ticket), ticket.BlobID, ticket.Writing, tid, id); err != nil {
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
	q := `SELECT 1 FROM ` + s.tbl("files") + ` WHERE folder=$1 AND blob=$2 AND NOT deleted LIMIT 1`
	if !s.isNative() {
		q = `SELECT 1 FROM ` + s.tbl("files") + ` WHERE folder=$1 AND ` + s.fn("ds_file_blob") + `(data)=$2 AND NOT ` + s.fn("ds_file_deleted") + `(data) LIMIT 1`
	}
	err := s.db.QueryRowContext(ctx, q, folder, blob).Scan(&one)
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
	blob := "files.blob"
	deleted := "files.deleted"
	if !s.isNative() {
		blob = s.fn("ds_file_blob") + "(files.data)"
		deleted = s.fn("ds_file_deleted") + "(files.data)"
	}
	rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT `+blob+` FROM `+s.tbl("files")+` files
JOIN `+s.tbl("folders")+` f ON f.id=files.folder
JOIN `+s.tbl("grants")+` g ON g.folder=files.folder AND g.principal=$3
WHERE files.folder=$1 AND `+blob+`=ANY($2) AND NOT `+deleted+`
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
	ver := "version"
	if !s.isNative() {
		ver = s.fn("ds_file_version") + "(data)"
	}
	return `SELECT data FROM ` + s.tbl("files") + ` WHERE folder=$1 AND ` + ver + `>$2 AND ` + ver + `<=$3 AND (` + ver + `, path)>($4,$5) ORDER BY ` + ver + `, path LIMIT 513`
}

func (s *PostgresMetaStore) listFolders(ctx context.Context, p Principal) ([]Folder, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	// Look up each matching grant's folder by primary key. LIMIT 1 keeps
	// PostgreSQL from flattening this into a scan of unrelated folders.
	rows, err := s.db.QueryContext(ctx, `
SELECT f.data, g.data
FROM `+s.tbl("grants")+` g
JOIN LATERAL (
	SELECT data FROM `+s.tbl("folders")+` WHERE id = g.folder AND live <> 0 LIMIT 1
) f ON true
WHERE g.principal = $1
ORDER BY g.folder`, principalKey(p))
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
	tx, err := s.beginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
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
SELECT data, owner, CASE WHEN NOT COALESCE(allocated, false)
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
