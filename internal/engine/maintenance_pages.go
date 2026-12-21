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
	ph                                 func(int) string
	table                              func(string) string
	deleted, blob, bareBlob, deletedAt string
	blobOf, deletedOf                  func(column string) string
	query                              func(context.Context, string, ...any) (*sql.Rows, func(), error)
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

func (d pageDialect) tickets(ctx context.Context, after, until string, limit int) ([]surveyedTicket, error) {
	where, args := d.keyRange("t.id", after, until)
	args = append(args, limit)
	out := []surveyedTicket{}
	e := pageRows(ctx, d, `SELECT t.data, f.data FROM `+d.table("tickets")+` t LEFT JOIN `+d.table("folders")+` f ON f.id=t.folder WHERE `+where+` ORDER BY t.id LIMIT `+d.ph(len(args)), args, func(rows *sql.Rows) error {
		var ticket, folder []byte
		var t surveyedTicket
		var f FolderRecord
		if e := rows.Scan(&ticket, &folder); e != nil {
			return e
		}
		if e := json.Unmarshal(ticket, &t.Ticket); e != nil {
			return e
		}
		if len(folder) > 0 {
			if e := json.Unmarshal(folder, &f); e != nil {
				return e
			}
		}
		t.epoch, t.folderDeleted = f.AuthEpoch, f.Deleted
		out = append(out, t)
		return nil
	})
	return out, e
}

func (d pageDialect) ids(ctx context.Context, table, filter, after, until string, limit int) ([]string, error) {
	where, args := d.keyRange("id", after, until)
	args = append(args, limit)
	out := []string{}
	e := pageRows(ctx, d, `SELECT id FROM `+d.table(table)+` WHERE `+where+filter+` ORDER BY id LIMIT `+d.ph(len(args)), args, func(rows *sql.Rows) error {
		var id string
		e := rows.Scan(&id)
		out = append(out, id)
		return e
	})
	return out, e
}

// unreferencedGarbage checks tickets and file rows in the statement that reads
// the garbage, so all three come from one snapshot. OFFSET 0 keeps Postgres
// probing files_blob for each key; as a join it may read the whole folder.
func (d pageDialect) unreferencedGarbage(ctx context.Context, folder string, keys []string) (map[string]Garbage, error) {
	out := make(map[string]Garbage, len(keys))
	e := pageRows(ctx, d, `SELECT g.id, g.data FROM `+d.table("garbage")+` g WHERE g.id>=`+d.ph(1)+` AND g.id<=`+d.ph(2)+` AND g.folder=`+d.ph(3)+
		` AND substr(g.id,34) NOT IN (SELECT `+d.blobOf("t.data")+` FROM `+d.table("tickets")+` t WHERE t.folder=`+d.ph(4)+`)`+
		` AND NOT EXISTS (SELECT 1 FROM `+d.table("files")+` f WHERE f.folder=`+d.ph(5)+` AND `+d.blobOf("f.data")+`=substr(g.id,34) AND NOT `+d.deletedOf("f.data")+` LIMIT 1 OFFSET 0)`+
		` ORDER BY g.id LIMIT `+d.ph(6), []any{keys[0], keys[len(keys)-1], folder, folder, folder, len(keys)}, func(rows *sql.Rows) error {
		var id string
		var data []byte
		var g Garbage
		e := rows.Scan(&id, &data)
		if e == nil {
			e = json.Unmarshal(data, &g)
		}
		out[id] = g
		return e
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
	return pageDialect{
		ph:        func(int) string { return "?" },
		table:     func(name string) string { return name },
		deleted:   `json_extract(data,'$.Deleted')=1`,
		blob:      `json_extract(data,'$.BlobID')`,
		bareBlob:  `json_extract(data,'$.BlobID')`,
		deletedAt: `json_extract(data,'$.DeletedAt')`,
		blobOf:    func(column string) string { return `json_extract(` + column + `,'$.BlobID')` },
		deletedOf: func(column string) string { return `COALESCE(json_extract(` + column + `,'$.Deleted'),0)` },
		// Selection stays on WAL readers; no unrelated rows enter a write transaction.
		query: func(ctx context.Context, q string, args ...any) (*sql.Rows, func(), error) {
			rows, e := s.reads.QueryContext(ctx, q, args...)
			return rows, func() {}, e
		},
	}
}
func (s *PostgresMetaStore) pages() pageDialect {
	return pageDialect{
		ph:        func(n int) string { return "$" + strconv.Itoa(n) },
		table:     s.tbl,
		deleted:   s.fn("ds_file_deleted") + `(data)`,
		blob:      s.fn("ds_file_blob") + `(data)`,
		bareBlob:  `COALESCE(` + s.fn("ds_file_blob") + `(data), '')`,
		deletedAt: s.fn("ds_file_deleted_at") + `(data)`,
		blobOf:    func(column string) string { return s.fn("ds_file_blob") + `(` + column + `)` },
		deletedOf: func(column string) string { return s.fn("ds_file_deleted") + `(` + column + `)` },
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
}

func (s *SQLiteMetaStore) ticketPage(ctx context.Context, after, until string, limit int) ([]surveyedTicket, error) {
	return s.pages().tickets(ctx, after, until, limit)
}
func (s *PostgresMetaStore) ticketPage(ctx context.Context, after, until string, limit int) ([]surveyedTicket, error) {
	return s.pages().tickets(ctx, after, until, limit)
}
func (s *SQLiteMetaStore) deletedFolders(ctx context.Context, after, until string, limit int) ([]string, error) {
	return s.pages().ids(ctx, "folders", " AND live=0", after, until, limit)
}
func (s *PostgresMetaStore) deletedFolders(ctx context.Context, after, until string, limit int) ([]string, error) {
	return s.pages().ids(ctx, "folders", " AND live=0", after, until, limit)
}
func (s *SQLiteMetaStore) garbagePage(ctx context.Context, after, until string, limit int) ([]string, error) {
	return s.pages().ids(ctx, "garbage", "", after, until, limit)
}
func (s *PostgresMetaStore) garbagePage(ctx context.Context, after, until string, limit int) ([]string, error) {
	return s.pages().ids(ctx, "garbage", "", after, until, limit)
}

// A batch of 256 held SQLite's one writer past its ceiling on a slow runner.
// At 64, a drain spends its time starting transactions.
func (s *SQLiteMetaStore) garbageBatch() int   { return 128 }
func (s *PostgresMetaStore) garbageBatch() int { return 256 }

func (s *SQLiteMetaStore) unreferencedGarbage(ctx context.Context, folder string, keys []string) (map[string]Garbage, error) {
	return s.pages().unreferencedGarbage(ctx, folder, keys)
}
func (s *PostgresMetaStore) unreferencedGarbage(ctx context.Context, folder string, keys []string) (map[string]Garbage, error) {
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
