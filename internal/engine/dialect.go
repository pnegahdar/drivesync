package engine

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
)

// sqlTx is the subset of *sql.Tx the shared metadata transaction uses.
type sqlTx interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
	PrepareContext(context.Context, string) (*sql.Stmt, error)
}

// boundTx rewrites ? placeholders to $n. SQLite passes *sql.Tx directly so its
// SQL text stays unchanged.
type boundTx struct {
	*sql.Tx
	dollar bool
	native bool
}

func (b boundTx) ExecContext(ctx context.Context, q string, args ...any) (sql.Result, error) {
	return b.Tx.ExecContext(ctx, ph(q, b.dollar), args...)
}
func (b boundTx) QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error) {
	return b.Tx.QueryContext(ctx, ph(q, b.dollar), args...)
}
func (b boundTx) QueryRowContext(ctx context.Context, q string, args ...any) *sql.Row {
	return b.Tx.QueryRowContext(ctx, ph(q, b.dollar), args...)
}
func (b boundTx) PrepareContext(ctx context.Context, q string) (*sql.Stmt, error) {
	return b.Tx.PrepareContext(ctx, ph(q, b.dollar))
}

func ph(q string, dollar bool) string {
	if !dollar || !strings.Contains(q, "?") {
		return q
	}
	var b strings.Builder
	b.Grow(len(q) + 8)
	n := 1
	for i := 0; i < len(q); i++ {
		if q[i] == '?' {
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n))
			n++
		} else {
			b.WriteByte(q[i])
		}
	}
	return b.String()
}

type lockedRoleKey struct{}
type accountLockKey struct{}

func appendIn(q string, args []any, column string, values []string, postgres bool) (string, []any) {
	if postgres {
		return q + column + " = ANY(?)", append(args, values)
	}
	q += column + " IN (" + strings.TrimSuffix(strings.Repeat("?,", len(values)), ",") + ")"
	for _, value := range values {
		args = append(args, value)
	}
	return q, args
}

func deleteFolderKeys(ctx context.Context, tx sqlTx, table, column, folder string, keys []string, postgres bool) error {
	if len(keys) == 0 {
		return nil
	}
	if postgres {
		_, err := tx.ExecContext(ctx, "DELETE FROM "+table+" WHERE folder=? AND "+column+" = ANY(?)", folder, keys)
		return err
	}
	for len(keys) > 0 {
		n := min(len(keys), 256)
		q, args := appendIn("DELETE FROM "+table+" WHERE folder=? AND ", []any{folder}, column, keys[:n], false)
		if _, err := tx.ExecContext(ctx, q, args...); err != nil {
			return err
		}
		keys = keys[n:]
	}
	return nil
}

func deleteIDs(ctx context.Context, tx sqlTx, table string, ids []string, postgres bool) error {
	if len(ids) == 0 {
		return nil
	}
	if postgres {
		_, err := tx.ExecContext(ctx, "DELETE FROM "+table+" WHERE id = ANY(?)", ids)
		return err
	}
	for len(ids) > 0 {
		n := min(len(ids), 256)
		q, args := appendIn("DELETE FROM "+table+" WHERE ", nil, "id", ids[:n], false)
		if _, err := tx.ExecContext(ctx, q, args...); err != nil {
			return err
		}
		ids = ids[n:]
	}
	return nil
}

func toInt64Column(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case uint64:
		return int64(x), true
	case int:
		return int64(x), true
	case int32:
		return int64(x), true
	default:
		return 0, false
	}
}

func writePostgresValues(ctx context.Context, tx sqlTx, prefix, suffix string, width int, args []any) error {
	if len(args) == 0 {
		return nil
	}
	head, ok := strings.CutSuffix(prefix, " VALUES ")
	if !ok {
		return ErrInvalid
	}
	for len(args) > 0 {
		n := min(len(args), 4096*width)
		chunk := args[:n]
		rows := n / width
		casts := make([]string, width)
		cols := make([]any, width)
		for col := range width {
			switch chunk[col].(type) {
			case string:
				vals := make([]string, rows)
				for r := range rows {
					vals[r] = chunk[r*width+col].(string)
				}
				casts[col] = "?::text[]"
				cols[col] = vals
			case []byte:
				vals := make([][]byte, rows)
				for r := range rows {
					b := chunk[r*width+col].([]byte)
					if b == nil {
						b = []byte{}
					}
					vals[r] = b
				}
				casts[col] = "?::bytea[]"
				cols[col] = vals
			case bool:
				vals := make([]bool, rows)
				for r := range rows {
					vals[r] = chunk[r*width+col].(bool)
				}
				casts[col] = "?::boolean[]"
				cols[col] = vals
			case int, int32:
				vals := make([]int32, rows)
				for r := range rows {
					v, ok := toInt64Column(chunk[r*width+col])
					if !ok {
						return ErrInvalid
					}
					vals[r] = int32(v)
				}
				casts[col] = "?::integer[]"
				cols[col] = vals
			case int64, uint64:
				vals := make([]int64, rows)
				for r := range rows {
					v, ok := toInt64Column(chunk[r*width+col])
					if !ok {
						return ErrInvalid
					}
					vals[r] = v
				}
				casts[col] = "?::bigint[]"
				cols[col] = vals
			default:
				return ErrInvalid
			}
		}
		q := head + " SELECT * FROM unnest(" + strings.Join(casts, ",") + ")" + suffix
		if _, err := tx.ExecContext(ctx, q, cols...); err != nil {
			return err
		}
		args = args[n:]
	}
	return nil
}

func isUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "UNIQUE constraint failed") || strings.Contains(msg, "SQLSTATE 23505")
}

type folderWaitState struct {
	version   uint64
	deleted   bool
	authEpoch string
	owner     Principal
}

func waitState(f FolderRecord) folderWaitState {
	return folderWaitState{
		version:   f.Folder.Version,
		deleted:   f.Deleted,
		authEpoch: f.AuthEpoch,
		owner:     f.Folder.Owner,
	}
}

// persistScoped loads the scoped rows, runs fn, and writes the diff.
// It does not commit. Postgres filters legacy ticket rows by PathID in Go. A read-only scope returns
// after the callback and leaves the caller to roll the snapshot back.
func persistScoped(ctx context.Context, tx sqlTx, fn func(*Metadata) error, postgres bool) (map[string]uint64, error) {
	scope, scoped := ScopeFromContext(ctx)
	var e error
	m := newMetadata()
	m.grantsLoaded = !scoped || scope.Owner || scope.Create || scope.Folder == ""
	old := map[string]map[string][]byte{}
	beforeFolders := map[string]folderWaitState{}
	// The expression each dialect's files_blob/files_b index is built on.
	nativeFiles := !postgres
	if btx, ok := tx.(boundTx); ok && postgres {
		nativeFiles = btx.native
	}
	fileBlobColumn := "blob"
	if postgres && !nativeFiles {
		fileBlobColumn = "ds_file_blob(data)"
	}
	for _, table := range []string{"folders", "grants", "files", "tickets", "garbage"} {
		old[table] = map[string][]byte{}
		q := "SELECT id,data FROM " + table
		if table == "files" {
			q = "SELECT folder || '/' || path,data FROM files"
		}
		if table == "grants" {
			q = "SELECT folder || '/' || principal,data FROM grants"
		}
		var args []any
		appendFilter := func(column string, values []string) {
			q, args = appendIn(q+" AND ", args, column, values, postgres)
		}
		if scoped {
			m.filesLoaded = !scope.NoFiles && scope.Paths == nil && scope.Blobs == nil
			switch {
			case scope.Folder != "":
				column := "folder"
				if table == "folders" {
					column = "id"
				}
				q += " WHERE " + column + "=?"
				args = []any{scope.Folder}
			case scope.Create:
				// Create reads no existing folder or child rows.
				if table == "tickets" && (scope.Tickets != nil || scope.TicketPaths != nil || scope.Blobs != nil) ||
					table == "garbage" && scope.Garbage != nil {
					m.transfersPartial = true
				}
				continue
			case scope.Principal.valid():
				column := "folder"
				if table == "folders" {
					column = "id"
				}
				q += " WHERE " + column + " IN (SELECT folder FROM grants WHERE principal=?)"
				args = []any{principalKey(scope.Principal)}
			default:
				q += " WHERE TRUE"
			}
			if table == "grants" && !m.grantsLoaded {
				if scope.Principal.valid() {
					if role, ok := ctx.Value(lockedRoleKey{}).(Role); ok {
						if f, exists := m.Folders[scope.Folder]; exists {
							if key := principalKey(scope.Principal); key != principalKey(f.Folder.Owner) {
								f.Grants[key] = role
								m.Folders[scope.Folder] = f
							}
						}
						if _, e = access(m, scope.Principal, scope.Folder, false, false); e != nil {
							return nil, e
						}
						continue
					}
					q += " AND principal=?"
					args = append(args, principalKey(scope.Principal))
				} else if scope.ReadOnly {
					continue
				}
			}
			if table == "files" {
				if scope.NoFiles || scope.Paths != nil && len(scope.Paths) == 0 || scope.Blobs != nil && len(scope.Blobs) == 0 {
					continue
				}
				if scope.Paths != nil {
					appendFilter("path", scope.Paths)
				}
				if scope.Blobs != nil {
					appendFilter(fileBlobColumn, scope.Blobs)
				}
			}
		}
		if scoped && (table == "tickets" || table == "garbage") {
			ids := scope.Tickets
			if table == "garbage" {
				ids = scope.Garbage
			}
			if ids != nil {
				m.transfersPartial = true
				if len(ids) == 0 {
					continue
				}
				appendFilter("id", ids)
			} else if table == "tickets" {
				if scope.TicketPaths != nil {
					m.transfersPartial = true
					if len(scope.TicketPaths) == 0 {
						continue
					}
					if postgres {
						q += " AND (path = ANY(?) OR path = '')"
						args = append(args, scope.TicketPaths)
					} else {
						appendFilter("json_extract(data,'$.PathID')", scope.TicketPaths)
					}
				}
				if scope.Blobs != nil {
					m.transfersPartial = true
					if len(scope.Blobs) == 0 {
						continue
					}
					appendFilter("blob", scope.Blobs)
				}
			}
		}
		rs, e := tx.QueryContext(ctx, q, args...)
		if e != nil {
			return nil, e
		}
		for rs.Next() {
			var id string
			var data []byte
			if e = rs.Scan(&id, &data); e != nil {
				rs.Close()
				return nil, e
			}
			if postgres && table == "tickets" {
				if scope, ok := ScopeFromContext(ctx); ok && scope.TicketPaths != nil {
					var probe Ticket
					if json.Unmarshal(data, &probe) == nil && !ticketPathSelected(scope.TicketPaths, probe.PathID) {
						continue
					}
				}
			}
			if table != "grants" || m.grantsLoaded {
				old[table][id] = data
			}
			switch table {
			case "grants":
				var role Role
				e = json.Unmarshal(data, &role)
				f := m.Folders[id[:32]]
				if id[33:] != principalKey(f.Folder.Owner) {
					f.Grants[id[33:]] = role
				}
				m.Folders[id[:32]] = f
			case "garbage":
				var v Garbage
				if e = json.Unmarshal(data, &v); e == nil {
					m.Garbage[id] = v
				}
			case "folders":
				var v FolderRecord
				if e = json.Unmarshal(data, &v); e == nil {
					v.Grants = map[string]Role{}
					if !scope.ReadOnly {
						beforeFolders[id] = waitState(v)
					}
					m.Folders[id] = v
					if m.Files[id] == nil {
						m.Files[id] = map[string]Row{}
					}
				}
			case "tickets":
				var v Ticket
				if e = json.Unmarshal(data, &v); e == nil {
					m.Tickets[id] = v
				}
			case "files":
				var v Row
				if e = json.Unmarshal(data, &v); e == nil {
					if m.Files[v.FolderID] == nil {
						m.Files[v.FolderID] = map[string]Row{}
					}
					m.Files[v.FolderID][v.PathID] = v
				}
			}
			if e != nil {
				rs.Close()
				return nil, e
			}
		}
		e = rs.Err()
		rs.Close()
		if e != nil {
			return nil, e
		}
		if table == "grants" {
			if scope, ok := ScopeFromContext(ctx); ok && scope.Folder != "" && scope.Principal.valid() {
				if _, e = access(m, scope.Principal, scope.Folder, false, false); e != nil {
					return nil, e
				}
			}
		}

	}
	if scoped && scope.ReadOnly {
		m.Prepare(m.filesLoaded)
		m.ctx = ctx
		return nil, fn(m)
	}
	lockAccount, _ := ctx.Value(accountLockKey{}).(func(string) error)
	loadedAccounts := map[string]Account{}
	m.loadAccount = func(key string) (Account, error) {
		if lockAccount != nil {
			if err := lockAccount(key); err != nil {
				return Account{}, err
			}
		}
		var data []byte
		err := tx.QueryRowContext(ctx, "SELECT data FROM accounts WHERE id=?", key).Scan(&data)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return Account{}, err
		}
		var a Account
		if len(data) > 0 {
			if err = json.Unmarshal(data, &a); err != nil {
				return Account{}, err
			}
		}
		loadedAccounts[key] = a
		return a, nil
	}
	if !scoped {
		rs, err := tx.QueryContext(ctx, "SELECT id FROM accounts ORDER BY id")
		if err != nil {
			return nil, err
		}
		var keys []string
		for rs.Next() {
			var key string
			if err = rs.Scan(&key); err != nil {
				rs.Close()
				return nil, err
			}
			keys = append(keys, key)
		}
		err = rs.Err()
		rs.Close()
		if err != nil {
			return nil, err
		}
		for _, key := range keys {
			if _, err = m.account(key); err != nil {
				return nil, err
			}
		}
	}
	m.Prepare(m.filesLoaded)
	if e = fn(m); e != nil {
		return nil, e
	}
	if e = m.Finish(); e != nil {
		return nil, e
	}
	accounts := []any{}
	for key, a := range m.Accounts {
		if a == loadedAccounts[key] {
			continue
		}
		b, err := json.Marshal(a)
		if err != nil {
			return nil, err
		}
		accounts = append(accounts, key, b)
	}
	if e = writeValues(ctx, tx, "INSERT INTO accounts(id,data) VALUES ", " ON CONFLICT(id) DO UPDATE SET data=excluded.data", 2, accounts); e != nil {
		return nil, e
	}

	next := map[string]map[string][]byte{"folders": {}, "grants": {}, "files": {}, "tickets": {}, "garbage": {}}
	for id, v := range m.Folders {
		b, e := json.Marshal(v)
		if e != nil {
			return nil, e
		}
		next["folders"][id] = b
		if m.grantsLoaded && !v.Deleted {
			next["grants"][id+"/"+principalKey(v.Folder.Owner)], _ = json.Marshal(Owner)
			for key, role := range v.Grants {
				next["grants"][id+"/"+key], _ = json.Marshal(role)
			}
		}
	}
	for f, rows := range m.Files {
		for p, v := range rows {
			b, e := json.Marshal(v)
			if e != nil {
				return nil, e
			}
			next["files"][f+"/"+p] = b
		}
	}
	for id, v := range m.Garbage {
		b, e := json.Marshal(v)
		if e != nil {
			return nil, e
		}
		next["garbage"][id] = b
	}
	for id, v := range m.Tickets {
		b, e := json.Marshal(v)
		if e != nil {
			return nil, e
		}
		next["tickets"][id] = b
	}
	for _, table := range []string{"folders", "grants", "files", "tickets", "garbage"} {
		if table == "grants" && !m.grantsLoaded {
			continue
		}
		prefix := "INSERT INTO " + table + "(id,folder,due,blob,writing,data) VALUES "
		suffix := " ON CONFLICT(id) DO UPDATE SET data=excluded.data,folder=excluded.folder,due=excluded.due,blob=excluded.blob,writing=excluded.writing"
		width := 6
		if table == "files" {
			prefix = "INSERT INTO files(folder,path,version,blob,deleted,deleted_at,data) VALUES "
			suffix = " ON CONFLICT(folder,path) DO UPDATE SET data=excluded.data,version=excluded.version,blob=excluded.blob,deleted=excluded.deleted,deleted_at=excluded.deleted_at"
			width = 7
		}
		if table == "grants" {
			prefix = "INSERT INTO grants(folder,principal,data) VALUES "
			suffix = " ON CONFLICT(folder,principal) DO UPDATE SET data=excluded.data"
			width = 3
		}
		if table == "folders" {
			prefix = "INSERT INTO folders(id,owner,name,live,version,allocated,snapshot_version,snapshot_horizon,data) VALUES "
			suffix = " ON CONFLICT(id) DO UPDATE SET data=excluded.data,owner=excluded.owner,name=excluded.name,live=excluded.live,version=excluded.version,allocated=excluded.allocated,snapshot_version=excluded.snapshot_version,snapshot_horizon=excluded.snapshot_horizon"
			width = 9
		}
		if postgres && table == "tickets" {
			prefix = "INSERT INTO tickets(id,folder,path,due,blob,writing,data) VALUES "
			suffix = " ON CONFLICT(id) DO UPDATE SET data=excluded.data,folder=excluded.folder,path=excluded.path,due=excluded.due,blob=excluded.blob,writing=excluded.writing"
			width = 7
		}
		if table == "garbage" {
			prefix = "INSERT INTO garbage(id,folder,size,writing,due,data) VALUES "
			suffix = " ON CONFLICT(id) DO UPDATE SET data=excluded.data,folder=excluded.folder,size=excluded.size,writing=excluded.writing,due=excluded.due"
			width = 6
		}
		updated, created := []any{}, []any{}
		for id, b := range next[table] {
			if bytes.Equal(b, old[table][id]) {
				continue
			}
			var args []any
			switch table {
			case "grants":
				args = []any{id[:32], id[33:], b}
			case "files":
				row := m.Files[id[:32]][id[33:]]
				args = []any{id[:32], id[33:], int64(row.Version), row.BlobID, row.Deleted, row.DeletedAt, b}
			case "folders":
				f := m.Folders[id]
				live := 1
				if f.Deleted {
					live = 0
				}
				args = []any{id, principalKey(f.Folder.Owner), f.Folder.Name, live, int64(f.Folder.Version), f.Allocated, int64(f.SnapshotVersion), int64(f.SnapshotHorizon), b}
			case "tickets":
				ticket := m.Tickets[id]
				due := ticketDue(ticket)
				args = []any{id, ticket.FolderID, due, ticket.BlobID, ticket.Writing, b}
				if postgres {
					args = []any{id, ticket.FolderID, ticket.PathID, due, ticket.BlobID, ticket.Writing, b}
				}
			case "garbage":
				g := m.Garbage[id]
				writing := 0
				if g.Writing {
					writing = 1
				}
				args = []any{id, g.FolderID, g.Size, writing, garbageDue(g), b}
			}
			if table == "folders" && old[table][id] == nil {
				created = append(created, args...)
			} else {
				updated = append(updated, args...)
			}
		}
		if e = writeValues(ctx, tx, prefix, suffix, width, updated); e != nil {
			return nil, e
		}
		if e = writeValues(ctx, tx, prefix, "", width, created); e != nil {
			if isUniqueViolation(e) {
				return nil, ErrConflict
			}
			return nil, e
		}
		if table == "files" || table == "grants" {
			column := "path"
			if table == "grants" {
				column = "principal"
			}
			var byFolder map[string][]string
			for id := range old[table] {
				if _, ok := next[table][id]; !ok {
					if byFolder == nil {
						byFolder = map[string][]string{}
					}
					folder := id[:32]
					byFolder[folder] = append(byFolder[folder], id[33:])
				}
			}
			for folder, keys := range byFolder {
				if e = deleteFolderKeys(ctx, tx, table, column, folder, keys, postgres); e != nil {
					return nil, e
				}
			}
			continue
		}
		var gone []string
		for id := range old[table] {
			if _, ok := next[table][id]; !ok {
				gone = append(gone, id)
			}
		}
		if e = deleteIDs(ctx, tx, table, gone, postgres); e != nil {
			return nil, e
		}
	}
	nowNs := scopeNowUnixNano(scope)
	changed := map[string]uint64{}
	for id, f := range m.Folders {
		after := waitState(f)
		before, ok := beforeFolders[id]
		if ok && (after.deleted && !before.deleted || after.authEpoch != before.authEpoch) {
			if _, e = tx.ExecContext(ctx, "UPDATE tickets SET due=? WHERE folder=? AND due>? AND (NOT writing OR ?)", nowNs, id, nowNs, after.deleted); e != nil {
				return nil, e
			}
		}
		if !ok {
			changed[id] = 0
			continue
		}
		if before == after {
			continue
		}
		if before.deleted != after.deleted || before.authEpoch != after.authEpoch || before.owner != after.owner || after.version <= before.version {
			changed[id] = 0
		} else {
			changed[id] = after.version
		}
	}
	for id := range beforeFolders {
		if _, ok := m.Folders[id]; !ok {
			changed[id] = 0
		}
	}
	if m.grantsLoaded {
		for id, data := range next["grants"] {
			if !bytes.Equal(data, old["grants"][id]) {
				changed[id[:32]] = 0
			}
		}
		for id := range old["grants"] {
			if _, ok := next["grants"][id]; !ok {
				changed[id[:32]] = 0
			}
		}
	}
	return changed, nil
}

func ticketPathSelected(paths []string, id string) bool {
	for _, p := range paths {
		if p == id {
			return true
		}
	}
	return false
}
