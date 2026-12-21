package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"strconv"
)

// Both dialects read the same pages. Every query is a range on an index and
// returns no more than its limit.

type pageDialect struct {
	ph                                          func(int) string
	table                                       func(string) string
	postgres                                    bool
	native                                      bool
	version, deleted, blob, bareBlob, deletedAt string
	versionOf, blobOf, deletedOf                func(column string) string
	query                                       func(context.Context, string, ...any) (*sql.Rows, func(), error)
}

func pageRows(ctx context.Context, d pageDialect, q string, args []any, scan func(*sql.Rows) error) error {
	rows, done, e := d.query(ctx, q, args...)
	if e != nil {
		return e
	}
	defer done()
	defer rows.Close()
	for rows.Next() {
		if e = scan(rows); e != nil {
			return e
		}
	}
	return rows.Err()
}

// keyRange is a range on one text key, for a query whose arguments follow it.
func (d pageDialect) keyRange(column, after, until string) (string, []any) {
	q, args := column+">"+d.ph(1), []any{after}
	if until != "" {
		q += " AND " + column + "<=" + d.ph(2)
		args = append(args, until)
	}
	return q, args
}

// dueRange restricts due rows to due <= now with an optional (due, id) cursor.
func (d pageDialect) dueRange(now int64, after, until dueKey) (string, []any) {
	args := []any{now}
	arg := func(v any) string { args = append(args, v); return d.ph(len(args)) }
	q := "due<=" + d.ph(1)
	if after != (dueKey{}) {
		q += " AND (due,id)>(" + arg(after.due) + "," + arg(after.id) + ")"
	}
	if until != (dueKey{}) {
		q += " AND (due,id)<=(" + arg(until.due) + "," + arg(until.id) + ")"
	}
	return q, args
}

func (d pageDialect) tickets(ctx context.Context, now int64, after, until dueKey, limit int) ([]surveyedTicket, error) {
	where, args := d.dueRange(now, after, until)
	args = append(args, limit)
	out := []surveyedTicket{}
	e := pageRows(ctx, d, `SELECT due, data FROM `+d.table("tickets")+` WHERE `+where+` ORDER BY due, id LIMIT `+d.ph(len(args)), args, func(rows *sql.Rows) error {
		var due int64
		var ticket []byte
		var t surveyedTicket
		if e := rows.Scan(&due, &ticket); e != nil {
			return e
		}
		if e := json.Unmarshal(ticket, &t.Ticket); e != nil {
			return e
		}
		t.due = due
		out = append(out, t)
		return nil
	})
	return out, e
}

func (d pageDialect) deletedFolders(ctx context.Context, after, until string, limit int) ([]deletedFolder, error) {
	where, args := d.keyRange("id", after, until)
	args = append(args, limit)
	out := []deletedFolder{}
	e := pageRows(ctx, d, `SELECT id, data FROM `+d.table("folders")+` WHERE `+where+` AND live=0 ORDER BY id LIMIT `+d.ph(len(args)), args, func(rows *sql.Rows) error {
		var id string
		var data []byte
		var f FolderRecord
		if e := rows.Scan(&id, &data); e != nil {
			return e
		}
		if e := json.Unmarshal(data, &f); e != nil {
			return e
		}
		out = append(out, deletedFolder{id: id, FolderRecord: f})
		return nil
	})
	return out, e
}

func (d pageDialect) garbage(ctx context.Context, now int64, after, until dueKey, limit int) ([]dueKey, error) {
	where, args := d.dueRange(now, after, until)
	args = append(args, limit)
	out := []dueKey{}
	e := pageRows(ctx, d, `SELECT due, id FROM `+d.table("garbage")+` WHERE `+where+` ORDER BY due, id LIMIT `+d.ph(len(args)), args, func(rows *sql.Rows) error {
		var k dueKey
		e := rows.Scan(&k.due, &k.id)
		out = append(out, k)
		return e
	})
	return out, e
}

// unreferencedGarbage checks tickets and file rows in the statement that reads
// the garbage, so all three come from one snapshot. OFFSET 0 keeps Postgres
// probing the (folder, blob) indexes for each key instead of scanning a folder.
func (d pageDialect) unreferencedGarbage(ctx context.Context, folder string, keys []string) (map[string]int64, error) {
	out := make(map[string]int64, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	args := []any{folder}
	where := `g.folder=` + d.ph(1) + ` AND `
	if d.postgres {
		args = append(args, keys)
		where += `g.id=ANY(` + d.ph(2) + `)`
	} else {
		where += `g.id IN (`
		for i, k := range keys {
			if i > 0 {
				where += `,`
			}
			args = append(args, k)
			where += d.ph(len(args))
		}
		where += `)`
	}
	arg := func(v any) string { args = append(args, v); return d.ph(len(args)) }
	q := `SELECT g.id, g.due FROM ` + d.table("garbage") + ` g WHERE ` + where +
		` AND NOT EXISTS (SELECT 1 FROM ` + d.table("tickets") + ` t WHERE t.folder=` + arg(folder) + ` AND t.blob=substr(g.id,34) LIMIT 1 OFFSET 0)` +
		` AND NOT EXISTS (SELECT 1 FROM ` + d.table("files") + ` f WHERE f.folder=` + arg(folder) + ` AND ` + d.blobOf("f.data") + `=substr(g.id,34) AND NOT ` + d.deletedOf("f.data") + ` LIMIT 1 OFFSET 0)` +
		` LIMIT ` + arg(len(keys))
	e := pageRows(ctx, d, q, args, func(rows *sql.Rows) error {
		var id string
		var due int64
		if err := rows.Scan(&id, &due); err != nil {
			return err
		}
		out[id] = due
		return nil
	})
	return out, e
}

func (d pageDialect) tombstones(ctx context.Context, after, until tombstoneKey, cutoff int64, limit int) ([]tombstone, error) {
	key := `(` + d.deletedAt + `,folder,path)`
	q := `SELECT ` + d.deletedAt + `,folder,path,` + d.bareBlob + ` FROM ` + d.table("files") + ` WHERE ` + d.deleted
	args := []any{}
	arg := func(v any) string { args = append(args, v); return d.ph(len(args)) }
	q += ` AND ` + key + `>(` + arg(after.at) + `,` + arg(after.folder) + `,` + arg(after.path) + `)`
	if until != (tombstoneKey{}) {
		q += ` AND ` + key + `<=(` + arg(until.at) + `,` + arg(until.folder) + `,` + arg(until.path) + `)`
	}
	if cutoff > 0 {
		q += ` AND ` + d.bareBlob + `='' AND ` + d.deletedAt + `>0 AND ` + d.deletedAt + `<` + arg(cutoff)
	} else {
		q += ` AND ` + d.blob + `<>''`
	}
	q += ` ORDER BY ` + d.deletedAt + `,folder,path LIMIT ` + arg(limit)
	out := []tombstone{}
	e := pageRows(ctx, d, q, args, func(rows *sql.Rows) error {
		var t tombstone
		e := rows.Scan(&t.at, &t.folder, &t.path, &t.blob)
		out = append(out, t)
		return e
	})
	return out, e
}

func (d pageDialect) folderRows(ctx context.Context, folder string, limit int) ([]Row, error) {
	out := []Row{}
	e := pageRows(ctx, d, `SELECT data FROM `+d.table("files")+` WHERE folder=`+d.ph(1)+` LIMIT `+d.ph(2), []any{folder, limit}, func(rows *sql.Rows) error {
		var data []byte
		var row Row
		if e := rows.Scan(&data); e != nil {
			return e
		}
		if e := json.Unmarshal(data, &row); e != nil {
			return e
		}
		out = append(out, row)
		return nil
	})
	return out, e
}

func (s *SQLiteMetaStore) pages() pageDialect {
	d := pageDialect{
		ph:    func(int) string { return "?" },
		table: func(name string) string { return name },
		// Selection stays on WAL readers; no unrelated rows enter a write transaction.
		query: func(ctx context.Context, q string, args ...any) (*sql.Rows, func(), error) {
			rows, e := s.reads.QueryContext(ctx, q, args...)
			return rows, func() {}, e
		},
	}
	applyFileDialect(&d, true, nil)
	return d
}
func (s *PostgresMetaStore) pages() pageDialect {
	d := pageDialect{
		ph:       func(n int) string { return "$" + strconv.Itoa(n) },
		table:    s.tbl,
		postgres: true,
		query: func(ctx context.Context, q string, args ...any) (*sql.Rows, func(), error) {
			tx, e := s.readTx(ctx)
			if e != nil {
				return nil, nil, e
			}
			rows, e := tx.QueryContext(ctx, q, args...)
			if e != nil {
				tx.Rollback()
				return nil, nil, e
			}
			return rows, func() { tx.Rollback() }, nil
		},
	}
	applyFileDialect(&d, s.isNative(), s.fn)
	return d
}

func (s *SQLiteMetaStore) ticketPage(ctx context.Context, now int64, after, until dueKey, limit int) ([]surveyedTicket, error) {
	return s.pages().tickets(ctx, now, after, until, limit)
}
func (s *PostgresMetaStore) ticketPage(ctx context.Context, now int64, after, until dueKey, limit int) ([]surveyedTicket, error) {
	return s.pages().tickets(ctx, now, after, until, limit)
}
func (s *SQLiteMetaStore) deletedFolders(ctx context.Context, after, until string, limit int) ([]deletedFolder, error) {
	return s.pages().deletedFolders(ctx, after, until, limit)
}
func (s *PostgresMetaStore) deletedFolders(ctx context.Context, after, until string, limit int) ([]deletedFolder, error) {
	return s.pages().deletedFolders(ctx, after, until, limit)
}
func (s *SQLiteMetaStore) garbagePage(ctx context.Context, now int64, after, until dueKey, limit int) ([]dueKey, error) {
	return s.pages().garbage(ctx, now, after, until, limit)
}
func (s *PostgresMetaStore) garbagePage(ctx context.Context, now int64, after, until dueKey, limit int) ([]dueKey, error) {
	return s.pages().garbage(ctx, now, after, until, limit)
}

// A batch of 256 held SQLite's one writer past its ceiling on a slow runner.
// At 64, a drain spends its time starting transactions.
func (s *SQLiteMetaStore) garbageBatch() int   { return 128 }
func (s *PostgresMetaStore) garbageBatch() int { return 256 }

func (s *SQLiteMetaStore) unreferencedGarbage(ctx context.Context, folder string, keys []string) (map[string]int64, error) {
	return s.pages().unreferencedGarbage(ctx, folder, keys)
}
func (s *PostgresMetaStore) unreferencedGarbage(ctx context.Context, folder string, keys []string) (map[string]int64, error) {
	return s.pages().unreferencedGarbage(ctx, folder, keys)
}
func (s *SQLiteMetaStore) tombstonePage(ctx context.Context, after, until tombstoneKey, cutoff int64, limit int) ([]tombstone, error) {
	return s.pages().tombstones(ctx, after, until, cutoff, limit)
}
func (s *PostgresMetaStore) tombstonePage(ctx context.Context, after, until tombstoneKey, cutoff int64, limit int) ([]tombstone, error) {
	return s.pages().tombstones(ctx, after, until, cutoff, limit)
}
func (s *SQLiteMetaStore) folderRows(ctx context.Context, folder string, limit int) ([]Row, error) {
	return s.pages().folderRows(ctx, folder, limit)
}
func (s *PostgresMetaStore) folderRows(ctx context.Context, folder string, limit int) ([]Row, error) {
	return s.pages().folderRows(ctx, folder, limit)
}
